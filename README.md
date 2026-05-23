# KafLens

KafLens is an observability and incident-intelligence platform for Apache
Kafka clusters. It turns the low-level metadata that brokers and consumer
groups expose into operational signal: time-series of throughput and lag,
hot-partition heatmaps, and rules-based incidents that surface degradation
before it becomes an outage.

The project is built as three independent Go services running against
TimescaleDB and NATS, deployable with one `docker compose up`.

```
                    ┌──────────────────────┐
                    │  Kafka cluster(s)    │
                    └──────────┬───────────┘
                               │ Admin API
                               ▼
          ┌────────────────────────────────────────┐
          │  kaflens-collector  (Go)               │
          │  ├─ scrapes brokers/topics/lag         │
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

## What it does

- **Consumer lag visibility.** Per-group, per-partition lag with summed
  rollups and a recent-window time series. The dashboard sorts groups by
  worst-case lag so you can find the slow consumer at a glance.
- **Throughput and partition load.** Per-topic messages-per-second
  derived from log-end deltas, plus a partition-load view that highlights
  skewed key distributions (a hot partition tax that is often invisible
  in raw broker metrics).
- **Cluster health.** Broker / controller / under-replicated-partition
  state, sampled on each poll and exposed through both the REST API
  and the live WebSocket stream.
- **Incident detection.** A pluggable rule engine that opens, dedupes,
  and auto-resolves incidents like:
  - `lag_spike` — current lag ≥ N× recent baseline
  - `rebalance_storm` — group rebalanced more than threshold within window
  - `under_replicated` — any partition with ISR < replicas
  - `hot_partition` — busiest partition ≥ N× the topic median
  - `throughput_collapse` — recent throughput < ratio × scaled baseline
- **Production-shaped operations.** All three services expose
  `/healthz`, `/readyz`, and Prometheus `/metrics`; logs are structured
  JSON via `zap`; shutdown is signal-driven and graceful.

## Repository layout

| Path                   | Purpose                                                       |
| ---------------------- | ------------------------------------------------------------- |
| `cmd/collector`        | Kafka scraper main                                            |
| `cmd/api`              | REST + WebSocket main                                         |
| `cmd/detector`         | Anomaly detector main                                         |
| `internal/kafka`       | Thin wrapper over `franz-go` exposing a `Scraper` interface   |
| `internal/storage`     | TimescaleDB pool, embedded migrations, read/write methods     |
| `internal/collector`   | Snapshot building, delta computation, rebalance edge detect   |
| `internal/api`         | chi router, WebSocket hub, embedded dashboard                 |
| `internal/detector`    | Rule engine + 5 built-in rules                                |
| `internal/pubsub`      | NATS publish/subscribe wrapper                                |
| `internal/obs`         | zap logger, Prometheus registry, healthz/readyz handlers      |
| `internal/models`      | Shared domain types (zero dependencies)                       |
| `internal/config`      | envconfig loader                                              |
| `docker-compose.yml`   | Full local stack (Kafka, Timescale, NATS, Prometheus, traffic)|
| `Dockerfile`           | Multi-stage build with `--build-arg SERVICE=…`                |
| `scripts/seed-kafka.sh`| Synthetic workload: skewed keys, slow consumer, etc.          |

## Running locally

Requires Docker (with the compose plugin) and Go 1.23+.

```bash
# Bring up the full stack: Kafka + TimescaleDB + NATS + Prometheus + KafLens.
make up

# Tail logs for the three KafLens services.
make logs

# Open the dashboard.
open http://localhost:8080
```

Other useful endpoints:

| URL                                                  | Purpose                  |
| ---------------------------------------------------- | ------------------------ |
| `http://localhost:8080/`                             | Dashboard                |
| `http://localhost:8080/api/v1/clusters/local/brokers`| REST: brokers            |
| `http://localhost:8080/api/v1/clusters/local/lag`    | REST: latest lag         |
| `ws://localhost:8080/ws`                             | WebSocket event stream   |
| `http://localhost:9090/`                             | Prometheus               |
| `http://localhost:8222/`                             | NATS monitoring          |
| `http://localhost:9101/metrics`                      | Collector metrics        |
| `http://localhost:9102/metrics`                      | Detector metrics         |
| `http://localhost:5432`                              | Postgres (kaflens/kaflens) |

Run tests:

```bash
make test            # unit tests
make test-race       # race detector (requires CGO)
KAFLENS_TEST_POSTGRES_DSN=postgres://kaflens:kaflens@localhost:5432/kaflens?sslmode=disable \
  go test ./internal/storage/...   # integration tests against a running Postgres
```

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) builds the
services, runs every test (including the storage integration test against
a TimescaleDB service container), and builds all three Docker images.

## Configuration

All services read their config from `KAFLENS_*` environment variables; the
defaults assume the docker-compose topology. Worth knowing:

| Variable                           | Default                          | Used by   | Notes |
| ---------------------------------- | -------------------------------- | --------- | ----- |
| `KAFLENS_CLUSTER_NAME`             | `local`                          | all       | Logical name used in DB rows and NATS subjects |
| `KAFLENS_KAFKA_BROKERS`            | `localhost:9092`                 | collector | Comma-separated list |
| `KAFLENS_POSTGRES_DSN`             | _required_                       | all       | TimescaleDB-flavoured Postgres |
| `KAFLENS_NATS_URL`                 | `nats://localhost:4222`          | all       |       |
| `KAFLENS_HTTP_ADDR`                | `:8080`                          | all       | Per-service: collector `:9101`, detector `:9102` |
| `KAFLENS_POLL_INTERVAL`            | `10s`                            | collector |       |
| `KAFLENS_DETECTOR_INTERVAL`        | `15s`                            | detector  |       |
| `KAFLENS_INCIDENT_RESOLVE_AFTER`   | `2m`                             | detector  | Open incidents auto-resolve if not re-seen for this long |
| `KAFLENS_LOG_LEVEL`                | `info`                           | all       |       |
| `KAFLENS_LOG_JSON`                 | `true`                           | all       | `false` for human-readable console output |

## Design decisions and tradeoffs

These are documented in more depth in [`docs/architecture.md`](docs/architecture.md);
the short version:

- **Three services, one repo.** Collector / detector / api share the same Go
  module but run as independent processes. We could have collapsed them into
  one binary to simplify deployment, but the operational profile of each is
  different: the collector is the only one that talks to Kafka, the detector
  is CPU-bound, the api is latency-sensitive. Keeping them split lets us
  scale and restart them independently.
- **Single source of truth for state in TimescaleDB.** NATS carries events
  *for low-latency fan-out*, never persistence. If a subscriber misses a
  message, the next snapshot (≤ 10 s) covers it. That removes a whole class
  of "did we deliver this?" bugs and lets the api be stateless.
- **Embedded migrations, no `golang-migrate`.** The migration set is small
  enough that an in-package runner is simpler than a dependency, and it
  removes the gap between "schema present on disk" and "schema applied" —
  every service applies its embedded migrations at startup, idempotently.
- **`franz-go` over `sarama` or `kafka-go`.** Modern, no-CGO, well-maintained,
  and its `kadm` package exposes exactly the metadata RPCs we need without
  forcing us to drive a producer/consumer just to enumerate groups.
- **Vanilla JS dashboard.** The frontend is intentionally framework-free.
  Frontend polish is not the point of this project; the dashboard is a thin
  presentation layer over the REST + WebSocket surface. Production deployments
  would more likely embed KafLens behind Grafana or a dedicated SaaS UI.
- **Wide-open CORS and WebSocket origin.** Same rationale: KafLens is meant
  to live behind ingress auth on an internal network. Real deployments
  should put a reverse proxy with allow-listing in front.
- **No JMX integration.** JMX would give us per-broker JVM-level metrics
  (request handler queue size, log flush latency, etc.) — useful but bulky.
  We deliberately stayed at the Kafka protocol layer; adding JMX is an
  obvious extension and would slot into the collector cleanly.

## Operational notes

- The collector keeps per-partition log-end offsets in memory to compute
  `messages_in` deltas. On restart the first scrape records `0` for every
  partition rather than the absolute log-end, so the dashboard doesn't show
  a giant fake spike.
- TimescaleDB has 14-day retention configured on every metric hypertable.
  Tune via `SELECT alter_job(...)` — no migration required.
- The unique partial index `uq_incidents_open` is what gives us idempotent
  incident upserts (one open incident per `(cluster, kind, subject)`).
  See `internal/storage/migrations/0001_init.sql`.
- The synthetic workload in `scripts/seed-kafka.sh` produces realistic
  pathologies (skewed keys → hot partition; deliberately slow consumer →
  lag growth) so the dashboard has something to show within seconds of
  startup, and so the detector rules can be observed firing live.
