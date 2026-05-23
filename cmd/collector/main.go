// Command kaflens-collector polls Kafka and writes time-series metrics to
// TimescaleDB. See README.md and docs/architecture.md for the bigger picture.
package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/kaflens/kaflens/internal/collector"
	"github.com/kaflens/kaflens/internal/config"
	kafkacli "github.com/kaflens/kaflens/internal/kafka"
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
		stderr("config: " + err.Error())
		os.Exit(1)
	}

	log, err := obs.NewLogger(cfg.LogLevel, cfg.LogJSON, "collector")
	if err != nil {
		stderr("logger: " + err.Error())
		os.Exit(1)
	}
	defer log.Sync() //nolint:errcheck

	log.Info("starting",
		zap.String("version", version),
		zap.String("commit", commit),
		zap.String("cluster", cfg.ClusterName),
		zap.Strings("brokers", cfg.KafkaBrokers),
		zap.Duration("poll_interval", cfg.PollInterval),
	)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// --- dependencies ------------------------------------------------------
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

	scraper, err := kafkacli.NewAdminClient(ctx, cfg.ClusterName, cfg.KafkaBrokers)
	if err != nil {
		log.Fatal("kafka", zap.Error(err))
	}
	defer scraper.Close()

	// --- HTTP (metrics + health) ------------------------------------------
	reg := obs.NewRegistry()
	metrics := collector.NewMetrics(reg)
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

	// --- collection loop --------------------------------------------------
	col := collector.New(cfg.ClusterName, scraper, store, bus, log)
	col.Metrics = metrics
	health.SetReady(true)

	if err := col.Run(ctx, cfg.PollInterval); err != nil {
		log.Error("collector exited", zap.Error(err))
	}

	cancel()
	if err := <-httpErrCh; err != nil {
		log.Error("http server", zap.Error(err))
	}
	log.Info("shutdown complete")
}

func stderr(s string) {
	_, _ = os.Stderr.WriteString(s + "\n")
}
