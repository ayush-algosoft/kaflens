// Command kaflens-api serves the REST + WebSocket surface that the dashboard
// (and any external consumer) talks to.
package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/kaflens/kaflens/internal/api"
	"github.com/kaflens/kaflens/internal/config"
	"github.com/kaflens/kaflens/internal/obs"
	"github.com/kaflens/kaflens/internal/pubsub"
	"github.com/kaflens/kaflens/internal/storage"
)

var (
	version = "dev"
	commit  = "unknown"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		os.Stderr.WriteString("config: " + err.Error() + "\n")
		os.Exit(1)
	}

	log, err := obs.NewLogger(cfg.LogLevel, cfg.LogJSON, "api")
	if err != nil {
		os.Stderr.WriteString("logger: " + err.Error() + "\n")
		os.Exit(1)
	}
	defer log.Sync() //nolint:errcheck

	log.Info("starting",
		zap.String("version", version),
		zap.String("commit", commit),
		zap.String("cluster", cfg.ClusterName),
		zap.String("addr", cfg.HTTPAddr),
	)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	store, err := storage.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Fatal("postgres", zap.Error(err))
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		log.Fatal("migrate", zap.Error(err))
	}

	bus, err := pubsub.Connect(ctx, cfg.NATSURL)
	if err != nil {
		log.Fatal("nats", zap.Error(err))
	}
	defer bus.Close()

	hub := api.NewHub(bus, log)
	go func() {
		if err := hub.Start(ctx); err != nil {
			log.Error("hub", zap.Error(err))
		}
	}()

	web, err := api.WebFS()
	if err != nil {
		log.Fatal("web fs", zap.Error(err))
	}

	srv := api.NewServer(cfg.ClusterName, store, hub, log, web)

	reg := obs.NewRegistry()
	health := obs.NewHealthState()

	// We compose: app routes first, then health/metrics on the same mux at
	// well-known paths. chi's router supports this via Mount.
	root := http.NewServeMux()
	obs.RegisterDefaults(root, health, reg)
	root.Handle("/", srv.Routes())

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           root,
		ReadHeaderTimeout: 5 * time.Second,
	}

	health.SetReady(true)
	if err := obs.RunServer(ctx, httpSrv); err != nil {
		log.Error("http", zap.Error(err))
	}
	log.Info("shutdown complete")
}
