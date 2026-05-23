# Architecture

This document covers the *why* and the *how it fits together*. For run
instructions and a feature list, see [`../README.md`](../README.md).

## Service responsibilities

### `kaflens-collector`

A polling agent. On every `KAFLENS_POLL_INTERVAL` (default 10 s) it:

1. Issues `Metadata`, `ListGroups`, `DescribeGroups`, `ListEndOffsets`, and
   `OffsetFetch` against the configured Kafka cluster via `franz-go`'s
   `kadm`.
2. Builds a `models.SnapshotPayload` — current state of brokers, topics,
   partitions, groups; per-partition log-end offsets; per-group committed
   offsets and computed lag.
3. Computes derived metrics that need historical context:
   - `messages_in` = current `log_end` minus previous `log_end`, clamped at 0
   - `rebalanced` = group transitioned *into* `PreparingRebalance`
4. Writes the snapshot to Timescale in a single transaction so readers
   never see a half-applied scrape.
5. Publishes a lightweight copy (without per-partition offsets) on NATS.

The collector is the only service that talks to Kafka.

### `kaflens-api`

The HTTP surface. The only service that handles user-facing requests.

- REST endpoints under `/api/v1/clusters/{cluster}/...` — see
  `internal/api/handlers.go` for the full set.
- WebSocket at `/ws` — every connected client receives every event the
  collector or detector publishes, fanned out via an in-memory `Hub`.
- An embedded static dashboard at `/`.

Slow WebSocket clients are dropped rather than backpressured. The event
stream is low-volume (one snapshot per `poll_interval`, plus one event
per new incident), so drop-on-slow keeps the api simple and prevents a
single bad client from blocking the broadcast.

### `kaflens-detector`

A NATS consumer plus a ticker. On every snapshot from the collector it
runs every registered `Rule` against `(snapshot, store, now)`. Each rule
returns zero or more `Finding`s, which the detector turns into
`UpsertOpenIncident` calls.

The dedupe contract is the unique partial index
`uq_incidents_open ON incidents (cluster, kind, subject) WHERE status='open'`.
A repeating finding refreshes `last_seen_at`; a new subject opens a new
incident. The ticker (every 30 s) closes any open incident whose
`last_seen_at` is older than `KAFLENS_INCIDENT_RESOLVE_AFTER`.

Rules take `(snapshot, store, time)` and are easy to unit-test without
Kafka — see `internal/detector/rules_test.go` and
`internal/detector/fixtures_test.go`.

## Data flow

```
┌──────────┐       Metadata,           ┌────────────────────────────┐
│  Kafka   │ ◀── OffsetFetch,          │ collector                  │
│          │     DescribeGroups, ...   │  - poll every N seconds    │
└──────────┘                           │  - delta computation       │
                                       │  - WriteSnapshot (TX)      │
                                       │  - Publish "snapshot" NATS │
                                       └─────┬──────────┬───────────┘
                                             │          │
                                             │ INSERT/  │ NATS:
                                             │ UPSERT   │ kaflens.events.<c>.snapshot
                                             ▼          ▼
                                      ┌────────────┐ ┌────────────────────────────┐
                                      │ Timescale  │ │ detector                   │
                                      │ DB         │ │  - subscribe snapshots     │
                                      │ (hypertbl) │ │  - run rules               │
                                      └─────┬──────┘ │  - UpsertOpenIncident      │
                                            │        │  - ResolveStaleIncidents   │
                                            │        │  - Publish "incident" NATS │
                                            │        └──────────┬─────────────────┘
                                            │ SELECT            │
                                            ▼                   ▼
                                      ┌─────────────────────────────────────────┐
                                      │ api                                     │
                                      │  - REST /api/v1/...                     │
                                      │  - WebSocket /ws                        │
                                      │  - embedded dashboard                   │
                                      └─────────────────────────────────────────┘
```

## Storage choice: TimescaleDB

- **One database for everything.** Catalog tables (brokers, topics,
  consumer groups, incidents) live alongside the time-series
  hypertables, removing a second store and the two-phase consistency
  that would imply.
- **SQL.** Detector rules and api handlers both write straightforward
  SQL with `time_bucket()`, `SUM(...)`, and window functions. The query
  language is the same on either side of the catalog/series boundary.
- **Retention.** `add_retention_policy` runs in the background and drops
  chunks older than the configured window — no operational ritual
  required.

The tradeoff: writes are heavier than on a dedicated TSDB. At the volume
of one organization's Kafka observability — at most a few thousand rows
per scrape per cluster — this is comfortably within budget.

## Transport choice: NATS

The collector → detector + api pipeline needs low-latency fan-out, not
durable queueing. Core NATS (without JetStream) provides exactly that
with a single small binary and no persistence story to maintain.
Subscribers that miss a message catch up on the next snapshot.

JetStream is a one-flag upgrade if a future use case requires replay or
guaranteed delivery.

## Why three services

The collector, detector, and api could be merged into one binary. They
are split because:

- **Different operational profiles.** The collector is the only service
  that needs Kafka credentials. The api is latency-sensitive and is
  typically run with multiple replicas behind a load balancer. The
  detector is CPU-bound during rule evaluation.
- **Failure isolation.** A panic in the rule engine should not take down
  the dashboard.
- **Image surface area.** Each Docker image only contains the code it
  needs.

The cost is three deployable artifacts. The docker-compose file and the
multi-target Dockerfile keep that cost low for local development and CI.

## Testing strategy

- **Unit tests** for pure logic — rule evaluation, snapshot delta
  computation, rebalance edge detection — run on every push and require
  no infrastructure.
- **Integration tests** for the storage layer, gated on
  `KAFLENS_TEST_POSTGRES_DSN`. CI runs them against a TimescaleDB
  service container. The test helper refuses to run against a DSN whose
  database name does not contain `test`, preventing accidental data
  loss in shared environments.
- **Image builds** for all three services in CI. Failed image builds
  fail the pipeline.

## Known limitations

- **Single cluster per service.** Each running collector is bound to one
  Kafka cluster (`KAFLENS_CLUSTER_NAME`). Multi-cluster support is
  achieved by running additional collectors against the same Postgres;
  the schema is already cluster-scoped.
- **No authentication / RBAC.** The HTTP surface is wide open. Suitable
  only for behind-ingress deployments.
- **Compile-time thresholds.** Detector rule thresholds are constants
  today. A config file or admin API endpoint to tune them per
  environment is an obvious next step.
- **No JMX integration.** Per-broker JVM-level metrics (request handler
  queue size, log flush latency, etc.) require JMX. The collector
  stays at the Kafka protocol layer today; adding a JMX scrape path
  would slot in alongside the existing one.
- **Threshold-based detection only.** No baseline forecasting or
  anomaly modelling. Useful next step: a simple EWMA-based baseline for
  slow-moving drift that fixed thresholds miss.
