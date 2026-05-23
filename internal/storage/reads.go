package storage

import (
	"context"
	"time"

	"github.com/ayush-algosoft/kaflens/internal/models"
)

// ListBrokers returns every broker we've ever seen for a cluster, sorted by id.
func (s *Store) ListBrokers(ctx context.Context, cluster string) ([]models.Broker, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT cluster, broker_id, host, port, COALESCE(rack,''), is_controller, last_seen_at
		  FROM brokers
		 WHERE cluster = $1
		 ORDER BY broker_id
	`, cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []models.Broker
	for rows.Next() {
		var b models.Broker
		if err := rows.Scan(&b.Cluster, &b.ID, &b.Host, &b.Port, &b.Rack, &b.IsController, &b.LastSeenAt); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Store) ListTopics(ctx context.Context, cluster string) ([]models.Topic, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT cluster, topic, partitions, replication, internal, last_seen_at
		  FROM topics WHERE cluster = $1 ORDER BY topic
	`, cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []models.Topic
	for rows.Next() {
		var t models.Topic
		if err := rows.Scan(&t.Cluster, &t.Name, &t.Partitions, &t.Replication, &t.Internal, &t.LastSeenAt); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) ListPartitions(ctx context.Context, cluster, topic string) ([]models.Partition, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT cluster, topic, partition, leader, replicas, isr, under_replicated, last_seen_at
		  FROM partitions WHERE cluster = $1 AND topic = $2 ORDER BY partition
	`, cluster, topic)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []models.Partition
	for rows.Next() {
		var p models.Partition
		if err := rows.Scan(&p.Cluster, &p.Topic, &p.Partition, &p.Leader, &p.Replicas, &p.ISR, &p.UnderReplicated, &p.LastSeenAt); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) ListConsumerGroups(ctx context.Context, cluster string) ([]models.ConsumerGroup, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT cluster, group_id, state, COALESCE(protocol,''), members, last_seen_at
		  FROM consumer_groups WHERE cluster = $1 ORDER BY group_id
	`, cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []models.ConsumerGroup
	for rows.Next() {
		var g models.ConsumerGroup
		if err := rows.Scan(&g.Cluster, &g.GroupID, &g.State, &g.Protocol, &g.Members, &g.LastSeenAt); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// LagPoint is one row of the consumer-lag time series, aggregated to the
// (group, topic) level (we sum lag across partitions).
type LagPoint struct {
	Ts      time.Time `json:"ts"`
	GroupID string    `json:"group_id"`
	Topic   string    `json:"topic"`
	Lag     int64     `json:"lag"`
}

// GroupLagSeries returns per-(group,topic) total lag for a recent window.
// `bucket` controls the time_bucket size (e.g., 30s, 1m).
func (s *Store) GroupLagSeries(ctx context.Context, cluster string, since time.Time, bucket time.Duration) ([]LagPoint, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT time_bucket($1::interval, ts) AS bucket, group_id, topic, SUM(lag)::bigint
		  FROM metric_consumer_lag
		 WHERE cluster = $2 AND ts >= $3
		 GROUP BY bucket, group_id, topic
		 ORDER BY bucket
	`, bucket, cluster, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LagPoint
	for rows.Next() {
		var p LagPoint
		if err := rows.Scan(&p.Ts, &p.GroupID, &p.Topic, &p.Lag); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// LatestGroupLag returns the most recent per-(group,topic) lag totals.
func (s *Store) LatestGroupLag(ctx context.Context, cluster string) ([]LagPoint, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT ON (group_id, topic) ts, group_id, topic, lag_sum
		  FROM (
		    SELECT ts, group_id, topic, SUM(lag) OVER (PARTITION BY ts, group_id, topic) AS lag_sum
		      FROM metric_consumer_lag
		     WHERE cluster = $1 AND ts > now() - INTERVAL '5 minutes'
		  ) s
		 ORDER BY group_id, topic, ts DESC
	`, cluster)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LagPoint
	for rows.Next() {
		var p LagPoint
		if err := rows.Scan(&p.Ts, &p.GroupID, &p.Topic, &p.Lag); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// ThroughputPoint is the per-topic messages-in rate aggregated to a bucket.
type ThroughputPoint struct {
	Ts            time.Time `json:"ts"`
	Topic         string    `json:"topic"`
	MessagesPerSec float64  `json:"messages_per_sec"`
}

func (s *Store) TopicThroughput(ctx context.Context, cluster string, since time.Time, bucket time.Duration) ([]ThroughputPoint, error) {
	// messages_in is a per-sample delta; dividing by the bucket width gives a rate.
	rows, err := s.pool.Query(ctx, `
		SELECT time_bucket($1::interval, ts) AS bucket,
		       topic,
		       SUM(messages_in)::double precision / EXTRACT(EPOCH FROM $1::interval) AS rate
		  FROM metric_partition_offsets
		 WHERE cluster = $2 AND ts >= $3
		 GROUP BY bucket, topic
		 ORDER BY bucket
	`, bucket, cluster, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ThroughputPoint
	for rows.Next() {
		var p ThroughputPoint
		if err := rows.Scan(&p.Ts, &p.Topic, &p.MessagesPerSec); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// PartitionLoad reports, for the latest sample, how many messages flowed
// through each (topic, partition) over the given window. Used to highlight
// hot partitions in the UI.
type PartitionLoad struct {
	Topic      string `json:"topic"`
	Partition  int32  `json:"partition"`
	MessagesIn int64  `json:"messages_in"`
}

func (s *Store) PartitionLoad(ctx context.Context, cluster string, since time.Time) ([]PartitionLoad, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT topic, partition, COALESCE(SUM(messages_in),0)::bigint AS m
		  FROM metric_partition_offsets
		 WHERE cluster = $1 AND ts >= $2
		 GROUP BY topic, partition
		 ORDER BY m DESC
	`, cluster, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PartitionLoad
	for rows.Next() {
		var p PartitionLoad
		if err := rows.Scan(&p.Topic, &p.Partition, &p.MessagesIn); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// RecentLagForGroup returns raw per-partition lag samples for a single group
// in a window — the detector uses these for spike/acceleration analysis.
func (s *Store) RecentLagForGroup(ctx context.Context, cluster, group string, since time.Time) ([]models.ConsumerLag, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT ts, cluster, group_id, topic, partition, committed, log_end, lag
		  FROM metric_consumer_lag
		 WHERE cluster=$1 AND group_id=$2 AND ts >= $3
		 ORDER BY ts
	`, cluster, group, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []models.ConsumerLag
	for rows.Next() {
		var l models.ConsumerLag
		if err := rows.Scan(&l.Ts, &l.Cluster, &l.GroupID, &l.Topic, &l.Partition, &l.Committed, &l.LogEnd, &l.Lag); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

// RecentRebalances returns the count of rebalances per group in the window.
func (s *Store) RecentRebalances(ctx context.Context, cluster string, since time.Time) (map[string]int, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT group_id, COUNT(*)::int
		  FROM metric_group_state
		 WHERE cluster=$1 AND ts >= $2 AND rebalanced = true
		 GROUP BY group_id
	`, cluster, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var g string
		var c int
		if err := rows.Scan(&g, &c); err != nil {
			return nil, err
		}
		out[g] = c
	}
	return out, rows.Err()
}

// ListIncidents returns recent incidents, newest first.
func (s *Store) ListIncidents(ctx context.Context, cluster string, status string, limit int) ([]models.Incident, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	q := `SELECT id, cluster, kind, severity, subject, summary, evidence, status, opened_at, last_seen_at, resolved_at
	        FROM incidents WHERE cluster=$1`
	args := []any{cluster}
	if status != "" {
		q += ` AND status=$2 ORDER BY opened_at DESC LIMIT $3`
		args = append(args, status, limit)
	} else {
		q += ` ORDER BY opened_at DESC LIMIT $2`
		args = append(args, limit)
	}
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []models.Incident
	for rows.Next() {
		var in models.Incident
		if err := rows.Scan(&in.ID, &in.Cluster, &in.Kind, &in.Severity, &in.Subject,
			&in.Summary, &in.Evidence, &in.Status, &in.OpenedAt, &in.LastSeenAt, &in.ResolvedAt); err != nil {
			return nil, err
		}
		out = append(out, in)
	}
	return out, rows.Err()
}

// AcknowledgeIncident moves an open incident to acknowledged.
func (s *Store) AcknowledgeIncident(ctx context.Context, id int64) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE incidents SET status='acknowledged' WHERE id=$1 AND status='open'`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
