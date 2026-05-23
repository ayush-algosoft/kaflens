package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/kaflens/kaflens/internal/models"
)

// UpsertCluster records that we've seen a cluster. Idempotent.
func (s *Store) UpsertCluster(ctx context.Context, name, bootstrap string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO clusters (name, bootstrap, first_seen_at, last_seen_at)
		VALUES ($1, $2, now(), now())
		ON CONFLICT (name) DO UPDATE
		   SET bootstrap = EXCLUDED.bootstrap,
		       last_seen_at = now()
	`, name, bootstrap)
	return err
}

// WriteSnapshot applies one collector scrape transactionally. We do this in a
// single tx so a reader never sees a half-populated view (e.g., new topic
// rows without their partitions). Hypertable inserts use CopyFrom for
// throughput; catalog upserts use batched ON CONFLICT updates.
func (s *Store) WriteSnapshot(ctx context.Context, snap *models.SnapshotPayload) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after commit

	if err := upsertBrokers(ctx, tx, snap.Brokers); err != nil {
		return fmt.Errorf("brokers: %w", err)
	}
	if err := upsertTopics(ctx, tx, snap.Topics); err != nil {
		return fmt.Errorf("topics: %w", err)
	}
	if err := upsertPartitions(ctx, tx, snap.Partitions); err != nil {
		return fmt.Errorf("partitions: %w", err)
	}
	if err := upsertGroups(ctx, tx, snap.ConsumerGroups); err != nil {
		return fmt.Errorf("groups: %w", err)
	}
	if err := insertOffsets(ctx, tx, snap.Offsets); err != nil {
		return fmt.Errorf("offsets: %w", err)
	}
	if err := insertLags(ctx, tx, snap.Lags); err != nil {
		return fmt.Errorf("lags: %w", err)
	}
	if err := insertBrokerSamples(ctx, tx, snap.BrokerSamples); err != nil {
		return fmt.Errorf("broker samples: %w", err)
	}
	if err := insertGroupSamples(ctx, tx, snap.GroupSamples); err != nil {
		return fmt.Errorf("group samples: %w", err)
	}

	return tx.Commit(ctx)
}

func upsertBrokers(ctx context.Context, tx pgx.Tx, rows []models.Broker) error {
	if len(rows) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, r := range rows {
		b.Queue(`
			INSERT INTO brokers (cluster, broker_id, host, port, rack, is_controller, last_seen_at)
			VALUES ($1,$2,$3,$4,NULLIF($5,''),$6, now())
			ON CONFLICT (cluster, broker_id) DO UPDATE
			   SET host = EXCLUDED.host,
			       port = EXCLUDED.port,
			       rack = EXCLUDED.rack,
			       is_controller = EXCLUDED.is_controller,
			       last_seen_at = now()
		`, r.Cluster, r.ID, r.Host, r.Port, r.Rack, r.IsController)
	}
	br := tx.SendBatch(ctx, b)
	defer br.Close()
	for range rows {
		if _, err := br.Exec(); err != nil {
			return err
		}
	}
	return nil
}

func upsertTopics(ctx context.Context, tx pgx.Tx, rows []models.Topic) error {
	if len(rows) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, r := range rows {
		b.Queue(`
			INSERT INTO topics (cluster, topic, partitions, replication, internal, last_seen_at)
			VALUES ($1,$2,$3,$4,$5, now())
			ON CONFLICT (cluster, topic) DO UPDATE
			   SET partitions = EXCLUDED.partitions,
			       replication = EXCLUDED.replication,
			       internal = EXCLUDED.internal,
			       last_seen_at = now()
		`, r.Cluster, r.Name, r.Partitions, r.Replication, r.Internal)
	}
	br := tx.SendBatch(ctx, b)
	defer br.Close()
	for range rows {
		if _, err := br.Exec(); err != nil {
			return err
		}
	}
	return nil
}

func upsertPartitions(ctx context.Context, tx pgx.Tx, rows []models.Partition) error {
	if len(rows) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, r := range rows {
		b.Queue(`
			INSERT INTO partitions (cluster, topic, partition, leader, replicas, isr, under_replicated, last_seen_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7, now())
			ON CONFLICT (cluster, topic, partition) DO UPDATE
			   SET leader = EXCLUDED.leader,
			       replicas = EXCLUDED.replicas,
			       isr = EXCLUDED.isr,
			       under_replicated = EXCLUDED.under_replicated,
			       last_seen_at = now()
		`, r.Cluster, r.Topic, r.Partition, r.Leader, r.Replicas, r.ISR, r.UnderReplicated)
	}
	br := tx.SendBatch(ctx, b)
	defer br.Close()
	for range rows {
		if _, err := br.Exec(); err != nil {
			return err
		}
	}
	return nil
}

func upsertGroups(ctx context.Context, tx pgx.Tx, rows []models.ConsumerGroup) error {
	if len(rows) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, r := range rows {
		b.Queue(`
			INSERT INTO consumer_groups (cluster, group_id, state, protocol, members, last_seen_at)
			VALUES ($1,$2,$3,NULLIF($4,''),$5, now())
			ON CONFLICT (cluster, group_id) DO UPDATE
			   SET state = EXCLUDED.state,
			       protocol = EXCLUDED.protocol,
			       members = EXCLUDED.members,
			       last_seen_at = now()
		`, r.Cluster, r.GroupID, r.State, r.Protocol, r.Members)
	}
	br := tx.SendBatch(ctx, b)
	defer br.Close()
	for range rows {
		if _, err := br.Exec(); err != nil {
			return err
		}
	}
	return nil
}

func insertOffsets(ctx context.Context, tx pgx.Tx, rows []models.PartitionOffset) error {
	if len(rows) == 0 {
		return nil
	}
	_, err := tx.CopyFrom(ctx,
		pgx.Identifier{"metric_partition_offsets"},
		[]string{"ts", "cluster", "topic", "partition", "log_start", "log_end", "messages_in"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			return []any{r.Ts, r.Cluster, r.Topic, r.Partition, r.LogStart, r.LogEnd, r.MessagesIn}, nil
		}),
	)
	return err
}

func insertLags(ctx context.Context, tx pgx.Tx, rows []models.ConsumerLag) error {
	if len(rows) == 0 {
		return nil
	}
	_, err := tx.CopyFrom(ctx,
		pgx.Identifier{"metric_consumer_lag"},
		[]string{"ts", "cluster", "group_id", "topic", "partition", "committed", "log_end", "lag"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			return []any{r.Ts, r.Cluster, r.GroupID, r.Topic, r.Partition, r.Committed, r.LogEnd, r.Lag}, nil
		}),
	)
	return err
}

func insertBrokerSamples(ctx context.Context, tx pgx.Tx, rows []models.BrokerSample) error {
	if len(rows) == 0 {
		return nil
	}
	_, err := tx.CopyFrom(ctx,
		pgx.Identifier{"metric_broker"},
		[]string{"ts", "cluster", "broker_id", "partitions_led", "under_replicated", "isr_shrinks_delta", "controller"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			return []any{r.Ts, r.Cluster, r.BrokerID, r.PartitionsLed, r.UnderReplicated, r.ISRShrinksDelta, r.Controller}, nil
		}),
	)
	return err
}

func insertGroupSamples(ctx context.Context, tx pgx.Tx, rows []models.GroupStateSample) error {
	if len(rows) == 0 {
		return nil
	}
	_, err := tx.CopyFrom(ctx,
		pgx.Identifier{"metric_group_state"},
		[]string{"ts", "cluster", "group_id", "state", "members", "rebalanced"},
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			return []any{r.Ts, r.Cluster, r.GroupID, r.State, r.Members, r.Rebalanced}, nil
		}),
	)
	return err
}

// ---------------------------------------------------------------------------
// Incidents
// ---------------------------------------------------------------------------

// UpsertOpenIncident creates a new open incident, or — if one already exists
// for the same (cluster, kind, subject) — updates its last_seen_at, severity,
// and evidence in place. Returns the resulting row and whether it was newly
// created (so the caller can decide whether to publish a notification).
func (s *Store) UpsertOpenIncident(ctx context.Context, in models.Incident) (out models.Incident, created bool, err error) {
	// Try insert first. If the partial unique index blocks us, fall through
	// to update.
	if in.OpenedAt.IsZero() {
		in.OpenedAt = time.Now().UTC()
	}
	if in.LastSeenAt.IsZero() {
		in.LastSeenAt = in.OpenedAt
	}
	if len(in.Evidence) == 0 {
		in.Evidence = []byte("{}")
	}

	err = s.pool.QueryRow(ctx, `
		INSERT INTO incidents (cluster, kind, severity, subject, summary, evidence, status, opened_at, last_seen_at)
		VALUES ($1,$2,$3,$4,$5,$6,'open',$7,$8)
		ON CONFLICT (cluster, kind, subject) WHERE status = 'open'
		DO UPDATE SET
		   severity     = EXCLUDED.severity,
		   summary      = EXCLUDED.summary,
		   evidence     = EXCLUDED.evidence,
		   last_seen_at = EXCLUDED.last_seen_at
		RETURNING id, opened_at, last_seen_at, (xmax = 0) AS inserted
	`,
		in.Cluster, in.Kind, in.Severity, in.Subject, in.Summary, in.Evidence,
		in.OpenedAt, in.LastSeenAt,
	).Scan(&in.ID, &in.OpenedAt, &in.LastSeenAt, &created)
	if err != nil {
		return models.Incident{}, false, err
	}
	in.Status = models.IncidentOpen
	return in, created, nil
}

// ResolveStaleIncidents marks any open incident whose last_seen_at is older
// than `before` as resolved. The detector calls this periodically so that
// transient incidents don't sit open forever once the underlying condition
// clears.
func (s *Store) ResolveStaleIncidents(ctx context.Context, cluster string, before time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE incidents
		   SET status = 'resolved', resolved_at = now()
		 WHERE cluster = $1 AND status = 'open' AND last_seen_at < $2
	`, cluster, before)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
