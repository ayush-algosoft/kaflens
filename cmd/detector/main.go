// Command kaflens-detector runs the anomaly-detection rules over collector
// snapshots and writes Incident rows. See internal/detector for the rule set.
package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/kaflens/kaflens/internal/config"
	"github.com/kaflens/kaflens/internal/detector"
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

	log, err := obs.NewLogger(cfg.LogLevel, cfg.LogJSON, "detector")
	if err != nil {
		os.Stderr.WriteString("logger: " + err.Error() + "\n")
		os.Exit(1)
	}
	defer log.Sync() //nolint:errcheck

	log.Info("starting",
		zap.String("version", version),
		zap.String("commit", commit),
		zap.String("cluster", cfg.ClusterName),
		zap.Duration("resolve_after", cfg.IncidentResolveAfter),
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

	reg := obs.NewRegistry()
	metrics := detector.NewMetrics(reg)
	health := obs.NewHealthState()

	mux := http.NewServeMux()
	obs.RegisterDefaults(mux, health, reg)
	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	httpErrCh := make(chan error, 1)
	go func() { httpErrCh <- obs.RunServer(ctx, httpSrv) }()

	det := detector.New(cfg.ClusterName, store, bus, log, cfg.IncidentResolveAfter)
	det.Metrics = metrics
	health.SetReady(true)

	if err := det.Run(ctx); err != nil {
		log.Error("detector exited", zap.Error(err))
	}

	cancel()
	if err := <-httpErrCh; err != nil {
		log.Error("http server", zap.Error(err))
	}
	log.Info("shutdown complete")
}
