# Verified local run

This document records the captured output from a complete local
bring-up of the stack on **2026-05-22**. Numeric values will differ on
other hosts and over time as the synthetic workload runs longer.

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

From the project root:

```bash
make up
```

After the build completes, every container reports healthy. The three
KafLens services hit `/readyz` approximately five seconds after
Postgres and NATS report healthy (the embedded migrator runs first).

```
NAME                  STATUS                       PORTS
kaflens-api           Up About an hour             0.0.0.0:8080->8080/tcp
kaflens-collector     Up 38 seconds                0.0.0.0:9101->9101/tcp
kaflens-detector      Up About an hour             0.0.0.0:9102->9102/tcp
kaflens-kafka         Up About an hour (healthy)   0.0.0.0:9092->9092/tcp
kaflens-nats          Up About an hour (healthy)
kaflens-prometheus    Up About an hour             0.0.0.0:9090->9090/tcp
kaflens-timescaledb   Up About an hour (healthy)   0.0.0.0:5432->5432/tcp
kaflens-traffic       Up About an hour
```

## Health checks

```text
$ curl -s http://localhost:8080/readyz
{"status":"ready"}

$ curl -s http://localhost:9101/readyz
{"status":"ready"}

$ curl -s http://localhost:9102/readyz
{"status":"ready"}
```

## Catalog endpoints

```text
$ curl -s http://localhost:8080/api/v1/clusters/local/brokers
[{"cluster":"local","broker_id":1,"host":"kafka","port":9092,
  "is_controller":true,"last_seen_at":"2026-05-22T22:30:20.623781Z"}]

$ curl -s http://localhost:8080/api/v1/clusters/local/topics
__consumer_offsets        partitions=50 internal=true
clickstream               partitions=12 internal=false
notifications             partitions=4  internal=false
orders                    partitions=6  internal=false
payments                  partitions=3  internal=false

$ curl -s http://localhost:8080/api/v1/clusters/local/consumer-groups
analytics-slow     state=Empty      members=0
notif-svc          state=Stable     members=1
orders-svc         state=Stable     members=1
payments-svc       state=Stable     members=1
```

The `analytics-slow` group cycles in and out of `Empty` because the
seed script re-launches its console consumer in a loop. This is by
design: it provides realistic input for rebalance detection and lets
its lag grow between bursts.

## Live metrics

The `analytics-slow` consumer is deliberately rate-limited and reads a
topic produced at 40 msg/s, so its lag grows monotonically until the
next batch:

```text
$ curl -s http://localhost:8080/api/v1/clusters/local/lag
group=analytics-slow    topic=clickstream      lag=43045
group=orders-svc        topic=orders           lag=   48
group=notif-svc         topic=notifications    lag=   31
group=payments-svc      topic=payments         lag=   23
```

The `clickstream` producer uses a skewed key set (`vip vip vip vip vip
vip vip vip user-a user-b user-c`), so partition 6 — where `vip`
hashes to — carries almost all the traffic:

```text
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

The remaining clickstream partitions sit at single-digit traffic —
exactly the partition-key pathology the platform is designed to
surface.

## Detector

Within approximately two minutes of fresh traffic, four open incidents
appear:

```json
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
    "summary": "Topic \"clickstream\" partition 6 carries 2095.0× the median partition's traffic (2095 vs 1 in 2m0s)"
  },
  {
    "kind": "hot_partition",
    "severity": "critical",
    "subject": "topic=notifications partition=3",
    "summary": "Topic \"notifications\" partition 3 carries 634.0× the median partition's traffic (634 vs 1 in 2m0s)"
  },
  {
    "kind": "hot_partition",
    "severity": "warning",
    "subject": "topic=payments partition=1",
    "summary": "Topic \"payments\" partition 1 carries 4.1× the median partition's traffic (420 vs 102 in 2m0s)"
  }
]
```

Observed behaviour:

- `hot_partition` fires on all three skewed topics with correctly scaled
  severity. The extreme skew on `clickstream` (2095× median) is
  critical; the mild 4× skew on `payments` is a warning.
- `lag_spike` fires once the `analytics-slow` lag exceeds roughly 200
  (5× the initial baseline). The rule uses a moving baseline (last 5
  minutes), so once the consumer settles into "permanently behind"
  steady state the baseline catches up and the rule quiets — the
  stale-resolution sweep then closes the incident. This is intended
  behaviour: a *spike* is a deviation, not a steady state.
- Stale-incident auto-resolution operated as designed:
  `kaflens_detector_incidents_auto_resolved_total = 2`.

## Prometheus

Prometheus successfully scrapes all three services:

```text
$ curl -s "http://localhost:9090/api/v1/query?query=kaflens_collector_scrapes_ok_total"
{"status":"success","data":{"resultType":"vector","result":[
  {"metric":{"__name__":"kaflens_collector_scrapes_ok_total",
             "instance":"collector:9101","job":"kaflens-collector"},
   "value":[1779486271.984,"24"]}
]}}
```

Detector counters confirm the rule engine is wired up correctly:

```
kaflens_detector_incidents_opened_total{rule="hot_partition"}  6
kaflens_detector_incidents_opened_total{rule="lag_spike"}      2
kaflens_detector_incidents_auto_resolved_total                 2
```

## Dashboard

The bundled static dashboard at `http://localhost:8080/` loads and
connects to the WebSocket. Each collector snapshot appears as a new
line in the event tail; per-tab tables refresh from the REST API every
10 seconds.

```text
$ curl -s -o /dev/null -w "HTTP %{http_code} - %{size_download}b\n" http://localhost:8080/
HTTP 200 - 3519b
$ curl -s -o /dev/null -w "HTTP %{http_code} - %{size_download}b\n" http://localhost:8080/app.js
HTTP 200 - 9070b
$ curl -s -o /dev/null -w "HTTP %{http_code} - %{size_download}b\n" http://localhost:8080/style.css
HTTP 200 - 3899b
```

## Tests

Unit tests pass without infrastructure:

```text
$ go test ./...
ok  github.com/ayush-algosoft/kaflens/internal/api         (cached)
ok  github.com/ayush-algosoft/kaflens/internal/collector   0.169s
ok  github.com/ayush-algosoft/kaflens/internal/detector    0.176s
ok  github.com/ayush-algosoft/kaflens/internal/storage     (cached)
```

Storage integration tests pass against a Timescale whose database name
contains `test` — a guardrail to prevent accidental truncation of
shared data:

```text
$ KAFLENS_TEST_POSTGRES_DSN="postgres://kaflens:kaflens@localhost:5432/kaflens_test?sslmode=disable" \
  go test -v ./internal/storage/...
=== RUN   TestMigrateIdempotent
--- PASS: TestMigrateIdempotent (0.13s)
=== RUN   TestWriteSnapshotAndRead
--- PASS: TestWriteSnapshotAndRead (0.15s)
=== RUN   TestUpsertOpenIncident
--- PASS: TestUpsertOpenIncident (0.12s)
PASS
ok  github.com/ayush-algosoft/kaflens/internal/storage     0.565s
```

## Issues surfaced during verification

Four issues were found and fixed during the first end-to-end bring-up:

1. **Retired upstream image.** `bitnami/kafka:3.7` was no longer
   available. Switched to the official `apache/kafka:3.8.0` image and
   adjusted the env-var prefix (`KAFKA_*` instead of `KAFKA_CFG_*`) and
   CLI tool path (`/opt/kafka/bin`).
2. **Migration race on parallel startup.** With three services calling
   `Migrate()` simultaneously, Postgres returned `duplicate key
   violates pg_type_typname_nsp_index` on the `CREATE EXTENSION`
   statement. Fixed by wrapping the migration in a session-scoped
   `pg_advisory_lock` (see `internal/storage/storage.go`).
3. **Empty `FetchOffsetsForTopics` call.** `kadm.FetchOffsetsForTopics`
   returns nothing when called with no topic arguments. Switched to
   `kadm.FetchOffsets`, which returns every committed offset for the
   group.
4. **Cluster-row self-healing.** After a test run truncated the
   `clusters` row, the collector kept failing on the foreign-key
   constraint because `UpsertCluster` only ran at startup. Moved the
   upsert into `pollOnce`; it is idempotent and recovers the row on the
   next scrape.

## Tear-down

```bash
make down
```

Removes every container and the Timescale volume. A subsequent
`make up` is faster because images and Go modules are already cached.
