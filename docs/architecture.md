# KafLens architecture

This doc covers the *why* and the *how it fits together* parts that don't
belong in the README. For end-user run instructions and feature lists, see
[`../README.md`](../README.md).

## Service responsibilities

### `kaflens-collector`

A polling agent. Every `KAFLENS_POLL_INTERVAL` (default 10 s) it:

1. Issues `Metadata`, `ListGroups`, `DescribeGroups`, `ListEndOffsets`,
   `ListStartOffsets`, and `OffsetFetch` against the configured Kafka
   bootstrap servers via `franz-go`'s `kadm`.
2. Builds a `models.SnapshotPayload` — current state of brokers, topics,
   partitions, groups, plus per-partition log endpoints and per-group
   committed offsets.
3. Computes derived metrics that require *historical* context:
   - `messages_in` = current `log_end` − previous `log_end` (clamped at 0)
   - `rebalanced` = group transitioned *into* `PreparingRebalance`
4. Writes the snapshot to Timescale in one transaction (so readers never
   see a half-applied scrape).
5. Publishes a `light` snapshot (without per-partition offsets) on NATS
   for live consumers.

The collector is the only service that talks to Kafka. Everything else
operates on the persisted view + the NATS event stream.

### `kaflens-api`

The HTTP surface. It is the only service that handles user-facing requests.

- REST endpoints under `/api/v1/clusters/{cluster}/…` — see
  `internal/api/handlers.go` for the full set.
- WebSocket at `/ws` — every connected client receives every event the
  collector or detector publishes, fan-out via an in-memory `Hub`.
- An embedded static dashboard at `/`.

Slow WebSocket clients are dropped rather than backpressured. The
event stream is intentionally low-volume (one snapshot per `poll_interval`,
plus one event per new incident), so drop-on-slow keeps the api simple
and prevents one bad client from blocking the broadcast.

### `kaflens-detector`

A NATS consumer plus a ticker. On every snapshot from the collector it
runs every registered `Rule` against `(snapshot, store, now)`. Each rule
returns zero or more `Finding`s, which the detector turns into
`UpsertOpenIncident` calls.

The dedupe contract is the unique partial index
`uq_incidents_open ON incidents (cluster, kind, subject) WHERE status='open'`.
A repeating finding refreshes `last_seen_at`; a new subject opens a new
incident. The ticker (every 30 s) closes any open incident whose
`last_seen_at` is older than `KAFLENS_INCIDENT_RESOLVE_AFTER` — the
condition has cleared.

Rules are pure functions of `(snapshot, store, time)`. That's why
`internal/detector/rules_test.go` and `internal/detector/fixtures_test.go`
can exercise them without Kafka or even (in some cases) a database.

## Data flow

```
┌──────────┐       Metadata,           ┌────────────────────────────┐
│  Kafka   │ ◀── OffsetFetch,         │ collector                  │
│          │     DescribeGroups, ...  │  - poll every Nseconds     │
└──────────┘                          │  - delta computation       │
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

## Why TimescaleDB?

Three things make Timescale the right choice over plain Postgres or a
purpose-built TSDB like InfluxDB or Prometheus:

1. **One database for everything.** Catalog tables (brokers, topics,
   consumer groups, incidents) live alongside the hypertables. We avoid
   a second store and the two-phase consistency that would imply.
2. **Real SQL.** Detector rules and api handlers both write straightforward
   SQL with `time_bucket()`, `SUM(...)`, and window functions. The query
   language doesn't shift when we cross the catalog/series boundary.
3. **Retention is a one-liner.** `add_retention_policy` runs in the
   background and drops chunks older than the configured window.

The downside: writes are a bit heavier than a dedicated TSDB would be,
and continuous aggregates require a small operational ritual to set up.
For the scale of one organization's Kafka observability, this is fine —
metric volume is at most a few thousand rows per scrape per cluster.

## Why NATS?

The collector → detector + api pipeline needs *low-latency* fan-out, not
durable queueing. NATS core (no JetStream) gives us that with a single
small binary and no persistence story to maintain. Subscribers that
disconnect simply miss a few seconds of updates; the next snapshot
catches them up.

If we ever need replay or guaranteed delivery (e.g., a downstream
auditing service), JetStream is a one-flag upgrade — the wire protocol
is the same.

## Why not a single binary?

You could absolutely merge collector, api, and detector into one
process. Reasons we didn't:

- **Different operational profiles.** The collector is the only service
  that needs Kafka credentials. The api is latency-sensitive and you'll
  want multiple replicas behind a load balancer. The detector is
  CPU-bound during rule evaluation. Three binaries lets each scale on
  its own.
- **Failure isolation.** A panic in the rule engine should not take
  down the dashboard.
- **Image surface area.** Each Docker image only contains the code it
  needs. The collector image, for instance, has no HTTP handlers; the
  api image has no Kafka client.

The cost is having three things to deploy. The docker-compose file and
the multi-target Dockerfile keep that cost low for local dev and CI.

## Testing strategy

- **Unit tests** for pure logic (rule evaluation, median, snapshot delta
  computation, rebalance edge detection). These run on every push and
  need no infrastructure.
- **Integration tests** for the storage layer, gated on
  `KAFLENS_TEST_POSTGRES_DSN`. CI runs them against a real TimescaleDB
  service container; developers can run them locally by exporting the
  same DSN against `make up`'s Postgres.
- **Build verification** for the api router and Docker images. CI fails
  if any of the three image builds break.

We deliberately did *not* write a heavy end-to-end test harness that
spins up Kafka. That belongs in a follow-on test suite; the synthetic
workload in `scripts/seed-kafka.sh` is the practical substitute for
local verification.

## Known limitations / future work

- **One cluster per service.** Each service is tied to one Kafka cluster
  (the `KAFLENS_CLUSTER_NAME`). Multi-cluster support would require either
  multiple collector instances writing into the same Postgres (already
  supported by the schema) or a tenant-aware collector.
- **No authentication / RBAC.** The HTTP surface is wide open. Suitable
  for behind-ingress deployments only.
- **Detector rules are not configurable at runtime.** Thresholds are
  compile-time constants today; a config file or admin API endpoint to
  tune them per environment is an obvious next step.
- **No JMX integration.** See README.
- **No anomaly ML.** All rules are threshold-based today. A baseline
  forecasting layer (Prophet, simple EWMA, etc.) would catch
  slower-moving degradations that fixed thresholds miss.
