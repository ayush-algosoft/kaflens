-- KafLens schema. Applied at service startup by the embedded migrator —
-- see Store.Migrate in internal/storage/storage.go. Idempotent.
--
-- Design notes:
--   * `metric_*` tables are TimescaleDB hypertables, partitioned by time.
--     We keep dimensions normalized as columns (cluster, topic, partition,
--     consumer_group) so queries can leverage continuous aggregates later.
--   * Incident table is *not* a hypertable — incident volume is low and we
--     want efficient point lookups + status updates.
--   * Indexes are intentionally minimal; we add more as query patterns prove
--     themselves under real load.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ---------------------------------------------------------------------------
-- Catalog tables (current state, latest-wins)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS clusters (
  name          text PRIMARY KEY,
  bootstrap     text NOT NULL,
  first_seen_at timestamptz NOT NULL DEFAULT now(),
  last_seen_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS brokers (
  cluster      text NOT NULL REFERENCES clusters(name) ON DELETE CASCADE,
  broker_id    int  NOT NULL,
  host         text NOT NULL,
  port         int  NOT NULL,
  rack         text,
  is_controller boolean NOT NULL DEFAULT false,
  last_seen_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (cluster, broker_id)
);

CREATE TABLE IF NOT EXISTS topics (
  cluster      text NOT NULL REFERENCES clusters(name) ON DELETE CASCADE,
  topic        text NOT NULL,
  partitions   int  NOT NULL,
  replication  int  NOT NULL,
  internal     boolean NOT NULL DEFAULT false,
  last_seen_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (cluster, topic)
);

CREATE TABLE IF NOT EXISTS partitions (
  cluster        text NOT NULL,
  topic          text NOT NULL,
  partition      int  NOT NULL,
  leader         int  NOT NULL,
  replicas       int[] NOT NULL,
  isr            int[] NOT NULL,
  under_replicated boolean NOT NULL DEFAULT false,
  last_seen_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (cluster, topic, partition),
  FOREIGN KEY (cluster, topic) REFERENCES topics(cluster, topic) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS consumer_groups (
  cluster      text NOT NULL REFERENCES clusters(name) ON DELETE CASCADE,
  group_id     text NOT NULL,
  state        text NOT NULL,
  protocol     text,
  members      int  NOT NULL DEFAULT 0,
  last_seen_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (cluster, group_id)
);

-- ---------------------------------------------------------------------------
-- Time-series tables (hypertables)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS metric_partition_offsets (
  ts            timestamptz NOT NULL,
  cluster       text NOT NULL,
  topic         text NOT NULL,
  partition     int  NOT NULL,
  log_start     bigint NOT NULL,
  log_end       bigint NOT NULL,
  messages_in   bigint NOT NULL DEFAULT 0   -- delta since previous sample
);
SELECT create_hypertable('metric_partition_offsets', 'ts',
  chunk_time_interval => INTERVAL '1 day',
  if_not_exists       => TRUE);
CREATE INDEX IF NOT EXISTS idx_mpo_cluster_topic_ts
  ON metric_partition_offsets (cluster, topic, ts DESC);

CREATE TABLE IF NOT EXISTS metric_consumer_lag (
  ts             timestamptz NOT NULL,
  cluster        text NOT NULL,
  group_id       text NOT NULL,
  topic          text NOT NULL,
  partition      int  NOT NULL,
  committed      bigint NOT NULL,
  log_end        bigint NOT NULL,
  lag            bigint NOT NULL
);
SELECT create_hypertable('metric_consumer_lag', 'ts',
  chunk_time_interval => INTERVAL '1 day',
  if_not_exists       => TRUE);
CREATE INDEX IF NOT EXISTS idx_mcl_cluster_group_ts
  ON metric_consumer_lag (cluster, group_id, ts DESC);
CREATE INDEX IF NOT EXISTS idx_mcl_cluster_topic_ts
  ON metric_consumer_lag (cluster, topic, ts DESC);

CREATE TABLE IF NOT EXISTS metric_broker (
  ts                       timestamptz NOT NULL,
  cluster                  text NOT NULL,
  broker_id                int  NOT NULL,
  partitions_led           int  NOT NULL DEFAULT 0,
  under_replicated         int  NOT NULL DEFAULT 0,
  isr_shrinks_delta        int  NOT NULL DEFAULT 0,
  controller               boolean NOT NULL DEFAULT false
);
SELECT create_hypertable('metric_broker', 'ts',
  chunk_time_interval => INTERVAL '1 day',
  if_not_exists       => TRUE);
CREATE INDEX IF NOT EXISTS idx_mb_cluster_broker_ts
  ON metric_broker (cluster, broker_id, ts DESC);

CREATE TABLE IF NOT EXISTS metric_group_state (
  ts          timestamptz NOT NULL,
  cluster     text NOT NULL,
  group_id    text NOT NULL,
  state       text NOT NULL,
  members     int  NOT NULL,
  rebalanced  boolean NOT NULL DEFAULT false
);
SELECT create_hypertable('metric_group_state', 'ts',
  chunk_time_interval => INTERVAL '1 day',
  if_not_exists       => TRUE);
CREATE INDEX IF NOT EXISTS idx_mgs_cluster_group_ts
  ON metric_group_state (cluster, group_id, ts DESC);

-- Retention: drop metric chunks older than 14 days. Conservative default;
-- operators can tune via SELECT alter_job(...) without re-running migrations.
SELECT add_retention_policy('metric_partition_offsets', INTERVAL '14 days', if_not_exists => TRUE);
SELECT add_retention_policy('metric_consumer_lag',     INTERVAL '14 days', if_not_exists => TRUE);
SELECT add_retention_policy('metric_broker',           INTERVAL '14 days', if_not_exists => TRUE);
SELECT add_retention_policy('metric_group_state',      INTERVAL '14 days', if_not_exists => TRUE);

-- ---------------------------------------------------------------------------
-- Incidents
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS incidents (
  id            bigserial PRIMARY KEY,
  cluster       text NOT NULL,
  kind          text NOT NULL,            -- lag_spike | rebalance_storm | isr_shrink | hot_partition | throughput_collapse | under_replicated
  severity      text NOT NULL,            -- info | warning | critical
  subject       text NOT NULL,            -- e.g. "group=orders-svc topic=orders"
  summary       text NOT NULL,
  evidence      jsonb NOT NULL DEFAULT '{}'::jsonb,
  status        text NOT NULL DEFAULT 'open',  -- open | acknowledged | resolved
  opened_at     timestamptz NOT NULL DEFAULT now(),
  last_seen_at  timestamptz NOT NULL DEFAULT now(),
  resolved_at   timestamptz
);
CREATE INDEX IF NOT EXISTS idx_incidents_cluster_opened
  ON incidents (cluster, opened_at DESC);
CREATE INDEX IF NOT EXISTS idx_incidents_status
  ON incidents (status, opened_at DESC);
-- One open incident of a kind per subject (so the detector can upsert).
CREATE UNIQUE INDEX IF NOT EXISTS uq_incidents_open
  ON incidents (cluster, kind, subject)
  WHERE status = 'open';
