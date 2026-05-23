// Package api implements KafLens's HTTP and WebSocket surface.
//
// Most of the REST endpoints are thin wrappers over storage methods: parse
// query parameters, call the store, JSON-encode. The interesting work is in
// hub.go (the WebSocket fan-out) and the small bit of pagination/error
// handling here.
package api

import (
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"

	"github.com/ayush-algosoft/kaflens/internal/storage"
)

type Server struct {
	cluster string
	store   *storage.Store
	hub     *Hub
	log     *zap.Logger
	web     fs.FS // optional embedded static dashboard
}

func NewServer(cluster string, store *storage.Store, hub *Hub, log *zap.Logger, web fs.FS) *Server {
	return &Server{cluster: cluster, store: store, hub: hub, log: log, web: web}
}

func (s *Server) Routes() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RealIP)
	r.Use(middleware.RequestID)
	r.Use(s.requestLogger)
	r.Use(middleware.Recoverer)
	r.Use(corsAllowAll)

	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/clusters/{cluster}/brokers", s.listBrokers)
		r.Get("/clusters/{cluster}/topics", s.listTopics)
		r.Get("/clusters/{cluster}/topics/{topic}/partitions", s.listPartitions)
		r.Get("/clusters/{cluster}/consumer-groups", s.listGroups)
		r.Get("/clusters/{cluster}/lag", s.lag)
		r.Get("/clusters/{cluster}/throughput", s.throughput)
		r.Get("/clusters/{cluster}/partition-load", s.partitionLoad)
		r.Get("/clusters/{cluster}/incidents", s.listIncidents)
		r.Post("/clusters/{cluster}/incidents/{id}/ack", s.ackIncident)
	})

	r.Get("/ws", s.serveWS)

	// Serve the bundled dashboard if we have one.
	if s.web != nil {
		r.Handle("/*", http.FileServer(http.FS(s.web)))
	}

	return r
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

func (s *Server) listBrokers(w http.ResponseWriter, r *http.Request) {
	cluster := chi.URLParam(r, "cluster")
	rows, err := s.store.ListBrokers(r.Context(), cluster)
	respond(w, rows, err)
}

func (s *Server) listTopics(w http.ResponseWriter, r *http.Request) {
	cluster := chi.URLParam(r, "cluster")
	rows, err := s.store.ListTopics(r.Context(), cluster)
	respond(w, rows, err)
}

func (s *Server) listPartitions(w http.ResponseWriter, r *http.Request) {
	cluster := chi.URLParam(r, "cluster")
	topic := chi.URLParam(r, "topic")
	rows, err := s.store.ListPartitions(r.Context(), cluster, topic)
	respond(w, rows, err)
}

func (s *Server) listGroups(w http.ResponseWriter, r *http.Request) {
	cluster := chi.URLParam(r, "cluster")
	rows, err := s.store.ListConsumerGroups(r.Context(), cluster)
	respond(w, rows, err)
}

func (s *Server) lag(w http.ResponseWriter, r *http.Request) {
	cluster := chi.URLParam(r, "cluster")
	since := parseSince(r, 30*time.Minute)
	bucket := parseDuration(r, "bucket", 30*time.Second)
	mode := r.URL.Query().Get("mode") // "" => latest, "series" => time series

	if mode == "series" {
		rows, err := s.store.GroupLagSeries(r.Context(), cluster, since, bucket)
		respond(w, rows, err)
		return
	}
	rows, err := s.store.LatestGroupLag(r.Context(), cluster)
	respond(w, rows, err)
}

func (s *Server) throughput(w http.ResponseWriter, r *http.Request) {
	cluster := chi.URLParam(r, "cluster")
	since := parseSince(r, 30*time.Minute)
	bucket := parseDuration(r, "bucket", 30*time.Second)
	rows, err := s.store.TopicThroughput(r.Context(), cluster, since, bucket)
	respond(w, rows, err)
}

func (s *Server) partitionLoad(w http.ResponseWriter, r *http.Request) {
	cluster := chi.URLParam(r, "cluster")
	since := parseSince(r, 5*time.Minute)
	rows, err := s.store.PartitionLoad(r.Context(), cluster, since)
	respond(w, rows, err)
}

func (s *Server) listIncidents(w http.ResponseWriter, r *http.Request) {
	cluster := chi.URLParam(r, "cluster")
	status := r.URL.Query().Get("status")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	rows, err := s.store.ListIncidents(r.Context(), cluster, status, limit)
	respond(w, rows, err)
}

func (s *Server) ackIncident(w http.ResponseWriter, r *http.Request) {
	idStr := chi.URLParam(r, "id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		http.Error(w, "bad id", http.StatusBadRequest)
		return
	}
	if err := s.store.AcknowledgeIncident(r.Context(), id); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			http.Error(w, "incident not open or not found", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func respond(w http.ResponseWriter, v any, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if v == nil {
		_, _ = w.Write([]byte("[]"))
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}

func parseSince(r *http.Request, def time.Duration) time.Time {
	if raw := r.URL.Query().Get("since"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			return time.Now().Add(-d)
		}
	}
	return time.Now().Add(-def)
}

func parseDuration(r *http.Request, key string, def time.Duration) time.Duration {
	if raw := r.URL.Query().Get(key); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			return d
		}
	}
	return def
}

func corsAllowAll(next http.Handler) http.Handler {
	// We intentionally keep CORS wide open — KafLens is meant for internal
	// observability dashboards, often behind ingress auth. Real deployments
	// should put a reverse proxy with proper allow-listing in front.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)
		s.log.Debug("http",
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
			zap.Int("status", ww.Status()),
			zap.Int("bytes", ww.BytesWritten()),
			zap.Duration("elapsed", time.Since(start)),
		)
	})
}
