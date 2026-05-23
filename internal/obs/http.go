package obs

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// HealthState lets a service flip readiness on/off as its dependencies come
// and go. Liveness (/healthz) is intentionally cheap: if the process is
// answering HTTP we report 200. Readiness (/readyz) reflects real state.
type HealthState struct {
	ready atomic.Bool
}

func NewHealthState() *HealthState { return &HealthState{} }

func (h *HealthState) SetReady(v bool) { h.ready.Store(v) }

// RegisterDefaults wires /healthz, /readyz, and /metrics onto the given mux.
// Pass a *http.ServeMux or any other ServeMux-compatible router (chi's Mux
// implements the same Handle method).
type muxLike interface {
	Handle(pattern string, h http.Handler)
}

func RegisterDefaults(mux muxLike, health *HealthState, reg *prometheus.Registry) {
	mux.Handle("/healthz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "ts": time.Now().UTC()})
	}))
	mux.Handle("/readyz", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !health.ready.Load() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
	}))
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// RunServer starts srv and shuts it down gracefully when ctx is canceled.
// Returns the first error from ListenAndServe or shutdown.
func RunServer(ctx context.Context, srv *http.Server) error {
	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		} else {
			errCh <- nil
		}
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return <-errCh
	case err := <-errCh:
		return err
	}
}
