# How to Run KafLens

A step-by-step guide that assumes nothing. Follow it top to bottom.

Every command below is run from a terminal **in the project root** —
the folder that contains `docker-compose.yml`, `README.md`, and the
`cmd/` directory.

> **PowerShell users:** Windows PowerShell aliases `curl` to
> `Invoke-WebRequest`, which behaves differently from the real `curl`.
> If you see odd output, either run `curl.exe` instead of `curl`, or
> switch to Git Bash / Windows Terminal with WSL.

---

## Step 1 — Install Docker Desktop

The only required tool. Everything else (Go, Kafka, Postgres, NATS,
Prometheus) runs inside containers.

- Windows / macOS: <https://www.docker.com/products/docker-desktop>
- Linux: <https://docs.docker.com/engine/install/> plus the
  `docker-compose-plugin` package.

Verify it works:

```bash
docker --version
docker compose version
```

**Expected output** (versions may differ):

```
Docker version 27.3.1, build ce12230
Docker Compose version v2.29.7
```

If you get *"command not found"*, finish the install before going further.

---

## Step 2 — Open a terminal in the project root

`cd` into the directory that contains `docker-compose.yml`. Confirm
you are in the right place:

```bash
ls docker-compose.yml
```

**Expected output:**

```
docker-compose.yml
```

If you see *"No such file or directory"*, you are in the wrong
folder.

---

## Step 3 — Make sure Docker is running

Open Docker Desktop and wait until the whale icon stops animating and
reports *"Engine running"*. On Linux: `sudo systemctl start docker`.

Verify:

```bash
docker ps
```

**Expected output** (header only is fine):

```
CONTAINER ID   IMAGE   COMMAND   CREATED   STATUS   PORTS   NAMES
```

If you get *"Cannot connect to the Docker daemon"* or
*"open //./pipe/dockerDesktopLinuxEngine: …"*, Docker is not running yet.

---

## Step 4 — Check that the ports KafLens needs are free

KafLens publishes the following host ports. **None of them must be in
use** before you bring up the stack.

| Port  | Used by              | Why it's exposed                                   |
| ----- | -------------------- | -------------------------------------------------- |
| 8080  | `kaflens-api`        | Dashboard + REST + WebSocket                       |
| 9101  | `kaflens-collector`  | `/metrics`, `/healthz`, `/readyz`                  |
| 9102  | `kaflens-detector`   | `/metrics`, `/healthz`, `/readyz`                  |
| 5432  | `kaflens-timescaledb`| Postgres (for local psql / integration tests)     |
| 9092  | `kaflens-kafka`      | Kafka broker                                       |

Quickly check for collisions:

```bash
docker ps --filter "publish=8080" --filter "publish=9101" \
          --filter "publish=9102" --filter "publish=5432" \
          --filter "publish=9092"
```

**Expected output** (header only — no rows):

```
CONTAINER ID   IMAGE   COMMAND   CREATED   STATUS   PORTS   NAMES
```

If any container appears, stop or remove it before continuing
(`docker stop <name>`), or expect a *"port is already allocated"*
error in the next step.

For non-Docker processes holding a port, on macOS / Linux use
`lsof -i :8080`; on Windows use `netstat -ano | findstr :8080`.

---

## Step 5 — Bring up the stack

From the project root:

```bash
docker compose up --build -d
```

This pulls Kafka, TimescaleDB, NATS, and Prometheus images
(first run only — a few minutes), builds the three KafLens binaries
inside Docker (first run only — 1–2 minutes), and starts every
container in the background.

**Expected output** (final lines):

```
 Container kaflens-prometheus  Started
 Container kaflens-kafka       Started
 Container kaflens-nats        Started
 Container kaflens-timescaledb Started
 Container kaflens-api         Started
 Container kaflens-detector    Started
 Container kaflens-collector   Started
 Container kaflens-traffic     Started
```

The command exits once each container has launched. They become
*healthy* over the next ~30 seconds — that's the next step.

---

## Step 6 — Wait for every service to report healthy

```bash
docker compose ps
```

**Expected output** (status column trimmed for clarity):

```
NAME                  STATUS
kaflens-api           Up 30 seconds
kaflens-collector     Up 30 seconds
kaflens-detector      Up 30 seconds
kaflens-kafka         Up 1 minute (healthy)
kaflens-nats          Up 1 minute (healthy)
kaflens-prometheus    Up 1 minute
kaflens-timescaledb   Up 1 minute (healthy)
kaflens-traffic       Up 30 seconds
```

The three infra containers (`kafka`, `nats`, `timescaledb`) must say
`(healthy)`. If any still shows `(starting)`, wait another 10 seconds
and re-run.

Now confirm the three Go services are ready to serve traffic:

```bash
curl http://localhost:8080/readyz
curl http://localhost:9101/readyz
curl http://localhost:9102/readyz
```

**Expected output** (one per command):

```json
{"status":"ready"}
```

If you get `{"status":"not_ready"}`, wait 5–10 seconds and try again
— the service is still finishing its startup migration.

---

## Step 7 — Open the dashboard

In any browser, go to:

**<http://localhost:8080>**

You should see the KafLens dashboard with five tabs:

- **Overview** — broker / topic / consumer-group / incident summary
- **Consumer lag**
- **Throughput**
- **Partitions**
- **Incidents**

In the top-right corner, the pill should read **`ws: connected`** in
green. If it reads `ws: disconnected`, the WebSocket has not yet
established — refresh once after a few seconds.

---

## Step 8 — Verify data is flowing through the pipeline

Confirm the collector has populated the catalog tables and is
emitting metrics. Run these curls in sequence:

```bash
curl -s http://localhost:8080/api/v1/clusters/local/brokers
```

**Expected output:**

```json
[{"cluster":"local","broker_id":1,"host":"kafka","port":9092,"is_controller":true,"last_seen_at":"..."}]
```

```bash
curl -s http://localhost:8080/api/v1/clusters/local/topics
```

**Expected output** (at least five topics, including `clickstream`,
`orders`, `payments`, `notifications`, and `__consumer_offsets`):

```json
[{"cluster":"local","topic":"__consumer_offsets","partitions":50,"internal":true,...},
 {"cluster":"local","topic":"clickstream","partitions":12,"internal":false,...},
 ...]
```

```bash
curl -s http://localhost:8080/api/v1/clusters/local/lag
```

**Expected output** (within ~30 seconds of startup): non-empty array
with one row per `(group, topic)`, with the `analytics-slow` group on
`clickstream` carrying noticeably higher `lag` than the others.

If any of these returns `null` or `[]`, wait 20 seconds for the next
scrape cycle and retry.

---

## Step 9 — Watch incidents appear

The synthetic-workload container produces realistic traffic patterns
(skewed keys, deliberately slow consumer) so the detector has signal
to work with. Within roughly **two minutes** after startup, incidents
begin appearing.

```bash
curl -s "http://localhost:8080/api/v1/clusters/local/incidents?status=open&limit=20"
```

**Expected output** (within ~2 minutes):

```json
[
  {
    "kind": "hot_partition",
    "severity": "critical",
    "subject": "topic=clickstream partition=6",
    "summary": "Topic \"clickstream\" partition 6 carries 2095.0× the median partition's traffic ..."
  },
  {
    "kind": "hot_partition",
    "severity": "critical",
    "subject": "topic=notifications partition=3",
    ...
  },
  {
    "kind": "hot_partition",
    "severity": "warning",
    "subject": "topic=payments partition=1",
    ...
  }
]
```

Visit the **Incidents** tab in the dashboard — the same rows appear
there, with an *"ack"* button per row.

If the array is still empty after 3 minutes:

- Confirm the collector is scraping: `curl -s http://localhost:9101/metrics | grep scrapes_ok_total` should show a non-zero counter.
- Confirm the traffic generator is alive: `docker logs --tail 20 kaflens-traffic`.

---

## Step 10 — Explore the rest of the API

Each of these returns useful data once the pipeline has been running
for a few minutes:

```bash
# Per-topic messages/sec, 5-minute window, 30-second buckets:
curl -s "http://localhost:8080/api/v1/clusters/local/throughput?since=5m&bucket=30s"

# Lag as a time series (instead of just the latest sample):
curl -s "http://localhost:8080/api/v1/clusters/local/lag?mode=series&since=10m&bucket=30s"

# Hottest partitions over the last 5 minutes:
curl -s "http://localhost:8080/api/v1/clusters/local/partition-load?since=5m"

# Resolved + acknowledged incidents (full history):
curl -s "http://localhost:8080/api/v1/clusters/local/incidents?limit=100"

# Acknowledge an open incident (replace 1 with a real ID from step 9):
curl -X POST http://localhost:8080/api/v1/clusters/local/incidents/1/ack
```

The `ack` call returns HTTP 204 (no body) on success and HTTP 404 if
the incident is not open or does not exist.

---

## Step 11 — Inspect the database directly (optional)

For deeper inspection, open a `psql` session inside the Postgres
container:

```bash
docker exec -it kaflens-timescaledb psql -U kaflens -d kaflens
```

Useful queries:

```sql
-- Catalog
SELECT * FROM brokers;
SELECT topic, partitions FROM topics ORDER BY topic;
SELECT group_id, state, members FROM consumer_groups;

-- Most recent lag rows
SELECT ts, group_id, topic, partition, lag
  FROM metric_consumer_lag
  ORDER BY ts DESC
  LIMIT 20;

-- Top-of-mind incidents
SELECT id, kind, severity, subject, status, opened_at, last_seen_at
  FROM incidents
  ORDER BY opened_at DESC
  LIMIT 20;
```

Exit with `\q` then Enter.

---

## Step 12 — View logs and metrics

All three KafLens services emit structured JSON logs to stdout.

```bash
# Follow every container's logs:
docker compose logs -f

# Just the three KafLens services:
make logs

# A single service:
docker compose logs -f collector
docker compose logs -f api
docker compose logs -f detector
```

Press `Ctrl+C` to stop following.

Prometheus does not publish a host port (to avoid colliding with
other local stacks). To browse it:

```bash
docker compose port prometheus 9090
```

**Expected output** (port number will vary):

```
0.0.0.0:55432
```

Open the printed host:port in a browser. A useful query to confirm
Prometheus is scraping everything:

```
up{job=~"kaflens-.*"}
```

You should see three series, each with value `1`.

---

## Step 13 — Run the tests (optional)

This requires **Go 1.23 or later** installed locally.

### Unit tests — no Docker needed

```bash
go test ./...
```

**Expected output:**

```
ok  github.com/ayush-algosoft/kaflens/internal/api         0.4s
ok  github.com/ayush-algosoft/kaflens/internal/collector   0.2s
ok  github.com/ayush-algosoft/kaflens/internal/detector    0.2s
ok  github.com/ayush-algosoft/kaflens/internal/storage     0.2s   # integration tests are skipped without a DSN
```

### Race detector

Requires CGO (so a C toolchain — `gcc` on Linux/macOS, `mingw` on Windows):

```bash
make test-race
```

### Storage integration tests

The suite refuses to run against any DSN whose database name does not
contain the word `test`. Create a dedicated test database the first
time:

```bash
docker exec kaflens-timescaledb psql -U kaflens -d kaflens \
  -c "CREATE DATABASE kaflens_test;"
```

Then run the tests.

**bash / zsh / Git Bash:**

```bash
KAFLENS_TEST_POSTGRES_DSN="postgres://kaflens:kaflens@localhost:5432/kaflens_test?sslmode=disable" \
  go test -v ./internal/storage/...
```

**PowerShell:**

```powershell
$env:KAFLENS_TEST_POSTGRES_DSN = "postgres://kaflens:kaflens@localhost:5432/kaflens_test?sslmode=disable"
go test -v ./internal/storage/...
```

**Expected output:**

```
=== RUN   TestMigrateIdempotent
--- PASS: TestMigrateIdempotent (0.13s)
=== RUN   TestWriteSnapshotAndRead
--- PASS: TestWriteSnapshotAndRead (0.15s)
=== RUN   TestUpsertOpenIncident
--- PASS: TestUpsertOpenIncident (0.12s)
PASS
ok  github.com/ayush-algosoft/kaflens/internal/storage     0.565s
```

---

## Step 14 — Shut down

Stop the containers but **keep** the Postgres data:

```bash
docker compose stop
```

Start them again later with:

```bash
docker compose start
```

Fully tear down — removes containers, the docker network, **and** the
Postgres data volume (next startup is completely fresh):

```bash
docker compose down -v
```

Equivalent shortcut:

```bash
make down
```

---

## Common problems

### "port is already allocated"

Something else is bound to one of the ports listed in Step 4. Find
which Docker container holds it:

```bash
docker ps --filter "publish=8080"
```

Stop it (`docker stop <name>`), or stop the native process binding
the port, then re-run `docker compose up --build -d`.

### "Cannot connect to the Docker daemon"

Docker Desktop is not running yet. Start it and wait for the icon to
stop animating, then retry.

### Dashboard loads but every tab is empty

- Wait 30 seconds — the collector polls every 10 seconds, and the
  `hot_partition` rule needs ~2 minutes of history to compute a median.
- Confirm the collector is scraping successfully:
  `curl -s http://localhost:9101/metrics | grep scrapes_ok_total`.
- Confirm the traffic generator is alive:
  `docker logs --tail 20 kaflens-traffic`.

### Image pull failure (rate-limited, network error, etc.)

Re-run `docker compose up --build -d`. Pulls resume from where they
left off. If you are hitting Docker Hub rate limits, log in with
`docker login` before retrying.

### A container restarts repeatedly

```bash
docker compose logs --tail 100 <service>
```

The most common root cause is Docker Desktop being starved of memory.
Open Docker Desktop → Settings → Resources and give it at least 4 GB
of RAM.

### Integration tests fail with "connection refused"

The stack is not up yet (or has already been torn down). Run
`docker compose ps` and verify `kaflens-timescaledb` shows `(healthy)`.

### Integration tests skip with "refusing to run against DSN that doesn't contain 'test'"

Your DSN points at the production-style `kaflens` database. Either
create `kaflens_test` (see Step 13) and use that DSN, or — only if
you genuinely understand the risk — set
`KAFLENS_TEST_ALLOW_NONTEST_DB=1` for that run.

---

## Where to read next

- [`README.md`](README.md) — feature overview and design decisions
- [`docs/architecture.md`](docs/architecture.md) — service responsibilities, data flow, tradeoffs
- [`verified_local_run.md`](verified_local_run.md) — captured output from a real end-to-end run
