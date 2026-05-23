# KafLens

KafLens is an observability and incident-intelligence platform for Apache
Kafka clusters. It transforms the metadata that brokers and consumer groups
expose into operational signal: time-series of throughput and lag,
hot-partition heatmaps, and rules-based incidents that surface degradation
before it becomes an outage.

The platform is implemented as three independent Go services running
against TimescaleDB and NATS, deployable end-to-end with one
`docker compose up`.

```
                    ┌──────────────────────┐
                    │  Kafka cluster(s)    │
                    └──────────┬───────────┘
                               │ Admin API
                               ▼
          ┌────────────────────────────────────────┐
          │  kaflens-collector  (Go)               │
          │  ├─ scrapes brokers / topics / lag     │
          │  ├─ writes time-series to TimescaleDB  │
          │  └─ publishes snapshots to NATS        │
          └─────────┬──────────────────┬───────────┘
                    │ snapshots        │ writes
                    ▼                  ▼
          ┌────────────────┐   ┌──────────────────┐
          │  kaflens-      │   │  TimescaleDB     │
          │  detector (Go) │◀──┤  (PostgreSQL +   │
          │  rule engine   │   │   hypertables)   │
          │  → incidents   │   └────────┬─────────┘
          └────┬───────────┘            │
               │ incidents              │ reads
               ▼                        ▼
                    ┌────────────────────────────┐
                    │  kaflens-api (Go)          │
                    │  REST + WebSocket gateway  │
                    └──────────────┬─────────────┘
                                   ▼
                       Dashboard / Grafana / curl
```

## Capabilities

- **Consumer lag visibility.** Per-group, per-partition lag, summed rollups,
  and a recent-window time series. The dashboard sorts groups by worst-case
  lag for quick triage.
- **Throughput and partition load.** Per-topic messages-per-second derived
  from log-end deltas, plus a partition-load view that highlights skewed
  key distributions — the hot-partition tax that is often invisible in
  raw broker metrics.
- **Cluster health.** Broker / controller / under-replicated-partition
  state sampled on each poll, exposed via REST and a live WebSocket feed.
- **Incident detection.** Pluggable rule engine that opens, dedupes, and
  auto-resolves incidents:
  | Rule                  | Triggers when…                                          |
  | --------------------- | ------------------------------------------------------- |
  | `lag_spike`           | current lag ≥ N× recent baseline                        |
  | `rebalance_storm`     | rebalances per group ≥ threshold within window          |
  | `under_replicated`    | any partition has ISR < replicas                        |
  | `hot_partition`       | busiest partition ≥ N× the topic median                 |
  | `throughput_collapse` | recent throughput < ratio × scaled baseline             |
- **Production-shaped operations.** Every service exposes `/healthz`,
  `/readyz`, and Prometheus `/metrics`. Logs are structured JSON via
  `zap`. Shutdown is signal-driven and graceful.

## Repository layout

| Path                    | Purpose                                                       |
| ----------------------- | ------------------------------------------------------------- |
| `cmd/collector`         | Kafka scraper main                                            |
| `cmd/api`               | REST + WebSocket main                                         |
| `cmd/detector`          | Anomaly detector main                                         |
| `internal/kafka`        | `franz-go` wrapper exposing a `Scraper` interface             |
| `internal/storage`      | TimescaleDB pool, embedded migrations, read/write methods     |
| `internal/collector`    | Snapshot building, delta computation, rebalance detection    |
| `internal/api`          | chi router, WebSocket hub, embedded dashboard                 |
| `internal/detector`     | Rule engine and the five built-in rules                       |
| `internal/pubsub`       | NATS publish/subscribe wrapper                                |
| `internal/obs`          | zap logger, Prometheus registry, health endpoints             |
| `internal/models`       | Shared domain types (no external dependencies)                |
| `internal/config`       | Environment-driven config loader                              |
| `docker-compose.yml`    | Full local stack                                              |
| `Dockerfile`            | Multi-stage build, selected via `--build-arg SERVICE=…`       |
| `scripts/seed-kafka.sh` | Synthetic workload generator                                  |

## Quick start

Requires Docker (with the compose plugin) and Go 1.23+.

From the project root:

```bash
# Bring up the full stack: Kafka + TimescaleDB + NATS + Prometheus + KafLens.
make up

# Tail logs for the three KafLens services.
make logs

# Open the dashboard.
open http://localhost:8080
```

The first start takes a minute or two while images pull and Go builds.
Subsequent runs are cached.

Useful endpoints once the stack is up:

| URL                                                       | Purpose                  |
| --------------------------------------------------------- | ------------------------ |
| `http://localhost:8080/`                                  | Dashboard                |
| `http://localhost:8080/api/v1/clusters/local/brokers`     | REST: brokers            |
| `http://localhost:8080/api/v1/clusters/local/lag`         | REST: latest lag         |
| `http://localhost:8080/api/v1/clusters/local/incidents`   | REST: incidents          |
| `ws://localhost:8080/ws`                                  | WebSocket event stream   |
| `docker compose port prometheus 9090`                     | Prometheus (host port not pre-mapped) |
| `http://localhost:9101/metrics`                           | Collector metrics        |
| `http://localhost:9102/metrics`                           | Detector metrics         |

## Testing

```bash
make test          # unit tests (no external dependencies)
make test-race     # race detector (requires CGO)
make cover         # coverage report at coverage.html

# Storage integration tests, against the docker-compose Timescale or any
# other Postgres whose DSN contains "test".
KAFLENS_TEST_POSTGRES_DSN="postgres://kaflens:kaflens@localhost:5432/kaflens_test?sslmode=disable" \
  go test ./internal/storage/...
```

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) builds the
services, runs every test with the race detector against a TimescaleDB
service container, and builds all three Docker images.

## Configuration

All services read their configuration from `KAFLENS_*` environment
variables. Defaults match the docker-compose topology.

| Variable                         | Default                         | Used by   | Notes |
| -------------------------------- | ------------------------------- | --------- | ----- |
| `KAFLENS_CLUSTER_NAME`           | `local`                         | all       | Logical name used in DB rows and NATS subjects |
| `KAFLENS_KAFKA_BROKERS`          | `localhost:9092`                | collector | Comma-separated list |
| `KAFLENS_POSTGRES_DSN`           | required                        | all       | TimescaleDB-flavoured Postgres |
| `KAFLENS_NATS_URL`               | `nats://localhost:4222`         | all       |       |
| `KAFLENS_HTTP_ADDR`              | `:8080`                         | all       | Per-service in compose: collector `:9101`, detector `:9102` |
| `KAFLENS_POLL_INTERVAL`          | `10s`                           | collector |       |
| `KAFLENS_INCIDENT_RESOLVE_AFTER` | `2m`                            | detector  | Open incidents auto-resolve if not re-seen for this long |
| `KAFLENS_LOG_LEVEL`              | `info`                          | all       |       |
| `KAFLENS_LOG_JSON`               | `true`                          | all       | Set to `false` for human-readable console output |

## Design decisions

A fuller treatment is in [`docs/architecture.md`](docs/architecture.md);
the summary:

- **Three services, one repo.** Collector, detector, and api share the
  same Go module but run as independent processes. Each has a different
  operational profile — the collector is the only one that talks to
  Kafka, the api is latency-sensitive, the detector is CPU-bound during
  rule evaluation — so splitting them allows independent scaling and
  failure isolation.
- **TimescaleDB as the single source of truth.** NATS carries events for
  low-latency fan-out, not persistence. If a subscriber misses a
  message, the next snapshot (≤ 10 s) covers it. This keeps the api
  stateless.
- **Embedded migrations.** Each service applies its embedded SQL
  migrations at startup, idempotently and serialized via a Postgres
  advisory lock. There is no separate migrate step to remember.
- **`franz-go` over alternatives.** Modern, no-CGO Kafka client; its
  `kadm` sub-package exposes exactly the metadata RPCs the collector
  needs without forcing a producer/consumer to enumerate groups.
- **Vanilla JS dashboard.** Frontend polish is not the focus. The
  dashboard is a thin presentation layer over the REST and WebSocket
  surface. Production deployments would more likely embed KafLens behind
  Grafana or a dedicated SaaS UI.
- **No authentication.** The HTTP surface is wide open by design;
  KafLens is intended to live behind ingress auth on an internal
  network. A reverse proxy with allow-listing is the recommended
  deployment topology.

## Operational notes

- The collector keeps per-partition log-end offsets in memory to compute
  `messages_in` deltas. On restart the first scrape records `0` for every
  partition rather than the absolute log-end, avoiding a fake spike on
  the dashboard.
- TimescaleDB hypertables have a 14-day retention policy configured at
  migration time. Tune via `SELECT alter_job(...)` without re-running
  migrations.
- Idempotent incident upserts rely on a partial unique index
  (`uq_incidents_open`) — one open incident per
  `(cluster, kind, subject)`. See `internal/storage/migrations/0001_init.sql`.
- The synthetic workload in `scripts/seed-kafka.sh` produces realistic
  pathologies (skewed keys, deliberately slow consumer) so the dashboard
  has signal within seconds of startup, and so detector rules can be
  observed firing live.

## License

MIT. See [`LICENSE`](LICENSE).
