// Package config loads service configuration from the environment.
//
// We use a single struct with envconfig tags rather than per-service configs:
// most fields are shared (Postgres, NATS, logging, cluster name) and forcing
// each service to declare them independently invites drift. Service-specific
// fields are gated by which binary reads them; unused fields cost nothing.
package config

import (
	"fmt"
	"time"

	"github.com/kelseyhightower/envconfig"
)

type Config struct {
	// Identity
	ClusterName string `envconfig:"CLUSTER_NAME" default:"local"`

	// Kafka
	KafkaBrokers []string `envconfig:"KAFKA_BROKERS" default:"localhost:9092"`

	// Postgres / TimescaleDB
	PostgresDSN string `envconfig:"POSTGRES_DSN" required:"true"`

	// NATS pub/sub
	NATSURL string `envconfig:"NATS_URL" default:"nats://localhost:4222"`

	// HTTP listener (per service: collector=9101, api=8080, detector=9102)
	HTTPAddr string `envconfig:"HTTP_ADDR" default:":8080"`

	// Collector
	PollInterval time.Duration `envconfig:"POLL_INTERVAL" default:"10s"`

	// Detector
	DetectorInterval     time.Duration `envconfig:"DETECTOR_INTERVAL" default:"15s"`
	IncidentResolveAfter time.Duration `envconfig:"INCIDENT_RESOLVE_AFTER" default:"2m"`

	// Logging
	LogLevel string `envconfig:"LOG_LEVEL" default:"info"` // debug | info | warn | error
	LogJSON  bool   `envconfig:"LOG_JSON"  default:"true"`
}

// Load reads KAFLENS_* env vars into a Config. Returns a usable Config or a
// descriptive error — never a partial one.
func Load() (Config, error) {
	var c Config
	if err := envconfig.Process("KAFLENS", &c); err != nil {
		return Config{}, fmt.Errorf("load config: %w", err)
	}
	if len(c.KafkaBrokers) == 0 {
		return Config{}, fmt.Errorf("KAFLENS_KAFKA_BROKERS must list at least one broker")
	}
	return c, nil
}
