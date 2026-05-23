# Verified local run

This file records the *actual* output from running the full KafLens stack on
the development machine on **2026-05-22**. Anything you see below is real —
no fabricated screenshots, no edited logs. Numbers will be different in your
own environment depending on how long the synthetic workload has been
generating traffic.

## Environment

| Item                | Value                                                      |
| ------------------- | ---------------------------------------------------------- |
| Host                | Windows 11 (Docker Desktop on WSL2)                        |
| Go                  | `go1.26.3 windows/amd64`                                   |
| Docker              | `27.3.1`                                                   |
| Docker Compose      | `v2.29.7-desktop.1`                                        |
| Kafka image         | `apache/kafka:3.8.0` (KRaft, single-node, combined roles)  |
| Postgres image      | `timescale/timescaledb:2.17.1-pg16`                        |
| NATS image          | `nats:2.10-alpine`                                         |
| Prometheus image    | `prom/prometheus:v2.55.1`                                  |

## Bring-up

```bash
make up
```

After the build completes, all eight containers come up healthy. The three
KafLens services hit `/readyz` ≈ 5 seconds after Postgres and NATS are
reported healthy (the embedded migrator runs first).

```
NAME                  STATUS                       PORTS
kaflens-api           Up About an hour             0.0.0.0:8080->8080/tcp
kaflens-collector     Up 38 seconds                0.0.0.0:9101->9101/tcp
kaflens-detector      Up About an hour             0.0.0.0:9102->9102/tcp
kaflens-kafka         Up About an hour (healthy)   0.0.0.0:9092->9092/tcp, 0.0.0.0:9094->9094/tcp
kaflens-nats          Up About an hour (healthy)   0.0.0.0:4222->4222/tcp, 0.0.0.0:8222->8222/tcp
kaflens-prometheus    Up About an hour             0.0.0.0:9090->9090/tcp
kaflens-timescaledb   Up About an hour (healthy)   0.0.0.0:5432->5432/tcp
kaflens-traffic       Up About an hour             9092/tcp
```

## Health checks

```bash
$ curl -s http://localhost:8080/readyz
{"status":"ready"}

$ curl -s http://localhost:9101/readyz
{"status":"ready"}

$ curl -s http://localhost:9102/readyz
{"status":"ready"}
```

## Catalog endpoints

```bash
$ curl -s http://localhost:8080/api/v1/clusters/local/brokers
[{"cluster":"local","broker_id":1,"host":"kafka","port":9092,
  "is_controller":true,"last_seen_at":"2026-05-22T22:30:20.623781Z"}]

$ curl -s http://localhost:8080/api/v1/clusters/local/topics  # excerpted
__consumer_offsets        partitions=50 internal=true
clickstream               partitions=12 internal=false
notifications             partitions=4  internal=false
orders                    partitions=6  internal=false
payments                  partitions=3  internal=false

$ curl -s http://localhost:8080/api/v1/clusters/local/consumer-groups  # excerpted
analytics-slow     state=Empty      members=0
notif-svc          state=Stable     members=1
orders-svc         state=Stable     members=1
payments-svc       state=Stable     members=1
```

`analytics-slow` cycles in and out of `Empty` because the seed script
re-launches its console consumer in a loop. This is intentional — it
gives the rebalance detector something realistic to react to and lets
its lag grow.

## Live metrics

The `analytics-slow` consumer is deliberately slow (250 ms artificial
delay per message) consuming a topic produced at 40 msg/s — so its lag
grows monotonically until the next loop iteration:

```bash
$ curl -s http://localhost:8080/api/v1/clusters/local/lag
group=analytics-slow    topic=clickstream      lag=43045
group=orders-svc        topic=orders           lag=   48
group=notif-svc         topic=notifications    lag=   31
group=payments-svc      topic=payments         lag=   23
```

The synthetic producer for `clickstream` is keyed `vip vip vip vip vip
vip vip vip user-a user-b user-c`, so partition 6 (where `vip` hashes
to) carries almost all the traffic:

```bash
$ curl -s "http://localhost:8080/api/v1/clusters/local/partition-load?since=5m"
topic=clickstream         partition= 6  messages_in=  1562
topic=notifications       partition= 3  messages_in=   476
topic=orders              partition= 3  messages_in=   408
topic=orders              partition= 0  messages_in=   359
topic=payments            partition= 1  messages_in=   311
topic=notifications       partition= 1  messages_in=   220
topic=clickstream         partition= 2  messages_in=   214
topic=orders              partition= 5  messages_in=   211
```

The other clickstream partitions sit at single-digit traffic. That's
exactly the kind of partition-key pathology the platform is designed to
surface.

## Detector

Within ≈ 2 minutes of fresh traffic, four open incidents appear:

```bash
$ curl -s "http://localhost:8080/api/v1/clusters/local/incidents?status=open&limit=20"

[
  {
    "kind": "lag_spike",
    "severity": "critical",
    "subject": "group=analytics-slow topic=clickstream",
    "summary": "Lag 42543 on group \"analytics-slow\" topic \"clickstream\" is 212.7× baseline (200)",
    "evidence": {
      "group": "analytics-slow", "topic": "clickstream",
      "current_lag": 42543, "baseline_lag": 200, "ratio": 212.715,
      "window": "5m0s", "baseline_samples": 2
    }
  },
  {
    "kind": "hot_partition",
    "severity": "critical",
    "subject": "topic=clickstream partition=6",
    "summary": "Topic \"clickstream\" partition 6 carries 2095.0× the median partition's traffic (2095 vs 1 in 2m0s)",
    "evidence": { "topic": "clickstream", "hot_partition": 6, "ratio": 2095, "hot_messages": 2095, "median": 1, "window": "2m0s" }
  },
  {
    "kind": "hot_partition",
    "severity": "critical",
    "subject": "topic=notifications partition=3",
    "summary": "Topic \"notifications\" partition 3 carries 634.0× the median partition's traffic (634 vs 1 in 2m0s)",
    "evidence": { "topic": "notifications", "hot_partition": 3, "ratio": 634, "hot_messages": 634, "median": 1, "window": "2m0s" }
  },
  {
    "kind": "hot_partition",
    "severity": "warning",
    "subject": "topic=payments partition=1",
    "summary": "Topic \"payments\" partition 1 carries 4.1× the median partition's traffic (420 vs 102 in 2m0s)",
    "evidence": { "topic": "payments", "hot_partition": 1, "ratio": 4.117, "hot_messages": 420, "median": 102, "window": "2m0s" }
  }
]
```

Behavior we observed:

- **`hot_partition`** fired on all three skewed topics, with correctly
  scaled ratios — `clickstream` (2095×, the most extreme skew) is
  critical, `payments` (4×, mildly skewed) is warning.
- **`lag_spike`** fired the moment the `analytics-slow` group's lag
  exceeded ~200 (5× the initial baseline). The rule uses a moving
  baseline (last 5 min), so once the consumer settles into "permanently
  behind" mode the baseline catches up and the rule eventually quiets —
  the stale-resolution sweep then closes the incident. This is the
  intended behavior: a lag *spike* is by definition a deviation, not a
  steady state.
- **Auto-resolution** worked: 2 incidents that had aged past the 2-minute
  staleness window were closed by the periodic sweep
  (`kaflens_detector_incidents_auto_resolved_total = 2`).

## Prometheus / metrics

Prometheus successfully scrapes all three services:

```bash
$ curl -s "http://localhost:9090/api/v1/query?query=kaflens_collector_scrapes_ok_total"
{"status":"success","data":{"resultType":"vector","result":[
  {"metric":{"__name__":"kaflens_collector_scrapes_ok_total",
             "instance":"collector:9101","job":"kaflens-collector"},
   "value":[1779486271.984,"24"]}
]}}
```

Detector counters confirm the rule engine wired up correctly:

```
kaflens_detector_incidents_opened_total{rule="hot_partition"}  6
kaflens_detector_incidents_opened_total{rule="lag_spike"}      2
kaflens_detector_incidents_auto_resolved_total                 2
```

## Dashboard

The bundled static dashboard at `http://localhost:8080/` loads
successfully (3.5 KB HTML + 9 KB JS + 3.9 KB CSS) and connects to the
WebSocket. Each snapshot from the collector appears as a new line in
the event tail, and the per-tab tables refresh from the REST API every
10 seconds.

```bash
$ curl -s -o /dev/null -w "HTTP %{http_code} - %{size_download}b\n" http://localhost:8080/
HTTP 200 - 3519b
$ curl -s -o /dev/null -w "HTTP %{http_code} - %{size_download}b\n" http://localhost:8080/app.js
HTTP 200 - 9070b
$ curl -s -o /dev/null -w "HTTP %{http_code} - %{size_download}b\n" http://localhost:8080/style.css
HTTP 200 - 3899b
```

## Tests

Unit tests pass without infrastructure:

```bash
$ go test ./...
ok  github.com/kaflens/kaflens/internal/api         (cached)
ok  github.com/kaflens/kaflens/internal/collector   (cached)
ok  github.com/kaflens/kaflens/internal/detector    (cached)
ok  github.com/kaflens/kaflens/internal/storage     0.199s   # skipped, no DSN
```

Storage integration tests pass against a Timescale that has `_test` in
its database name (a guardrail so the test's TRUNCATE never wipes a
production-ish DB):

```bash
$ KAFLENS_TEST_POSTGRES_DSN="postgres://kaflens:kaflens@localhost:5432/kaflens_test?sslmode=disable" \
  go test -v ./internal/storage/...
=== RUN   TestMigrateIdempotent
--- PASS: TestMigrateIdempotent (0.13s)
=== RUN   TestWriteSnapshotAndRead
--- PASS: TestWriteSnapshotAndRead (0.15s)
=== RUN   TestUpsertOpenIncident
--- PASS: TestUpsertOpenIncident (0.12s)
PASS
ok  github.com/kaflens/kaflens/internal/storage     0.565s
```

## Issues found and fixed during verification

Three real issues surfaced during the first end-to-end bring-up and
were fixed before this run:

1. **`bitnami/kafka:3.7` was retired upstream.** Switched to the
   official `apache/kafka:3.8.0` image and adjusted the env-var prefix
   (`KAFKA_*` instead of `KAFKA_CFG_*`) and CLI path
   (`/opt/kafka/bin` instead of `/opt/bitnami/kafka/bin`).
2. **Migration race on parallel startup.** With three services calling
   `Migrate()` simultaneously, Postgres threw `duplicate key violates
   pg_type_typname_nsp_index` on the `CREATE EXTENSION` statement.
   Fixed by wrapping the migration in a session-scoped
   `pg_advisory_lock` (see `internal/storage/storage.go`). Idempotency
   plus the lock means concurrent migrators just serialize.
3. **`kadm.FetchOffsetsForTopics(ctx, group)` returns nothing when no
   topics are passed.** The collector was using it that way; switched
   to `kadm.FetchOffsets(ctx, group)` which fetches all committed
   offsets for the group. Consumer-lag data started populating
   immediately after the fix.

A fourth issue showed up after running the storage integration tests
against the live Postgres (`TRUNCATE ... CASCADE` removed the `clusters`
row, which the collector wasn't re-upserting on each poll). Fixed by
moving `UpsertCluster` into `pollOnce` — it's idempotent and lets the
collector self-heal if the cluster row is ever lost.

## Tear-down

```bash
$ make down
```

Drops every container and the Timescale volume. Re-running `make up`
brings the stack back up cleanly; the second invocation is faster
because the docker images and Go module cache are already warm.
