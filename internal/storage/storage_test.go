package storage_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kaflens/kaflens/internal/models"
	"github.com/kaflens/kaflens/internal/storage"
)

// dsn returns the test database DSN, or skips the test when not set.
// CI sets KAFLENS_TEST_POSTGRES_DSN to a fresh TimescaleDB service container.
// Locally, run `make up` then point this at a *separate* database so tests
// don't TRUNCATE the dashboard's live data. The check below is a guardrail —
// not perfect, but enough to prevent the obvious foot-gun.
func dsn(t *testing.T) string {
	t.Helper()
	v := os.Getenv("KAFLENS_TEST_POSTGRES_DSN")
	if v == "" {
		t.Skip("KAFLENS_TEST_POSTGRES_DSN not set; skipping integration test")
	}
	if !strings.Contains(v, "test") && os.Getenv("KAFLENS_TEST_ALLOW_NONTEST_DB") != "1" {
		t.Skipf("refusing to run against DSN that doesn't contain 'test' " +
			"(set KAFLENS_TEST_ALLOW_NONTEST_DB=1 to override): %s", v)
	}
	return v
}

func freshStore(t *testing.T) *storage.Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, err := storage.Open(ctx, dsn(t))
	require.NoError(t, err)
	require.NoError(t, store.Migrate(ctx))
	// Truncate everything so tests are independent. We don't drop tables —
	// migrations have already run, and truncate is much faster.
	_, err = store.Pool().Exec(ctx, `
		TRUNCATE TABLE incidents,
		               metric_partition_offsets,
		               metric_consumer_lag,
		               metric_broker,
		               metric_group_state,
		               partitions,
		               topics,
		               consumer_groups,
		               brokers,
		               clusters
		    RESTART IDENTITY CASCADE
	`)
	require.NoError(t, err)
	t.Cleanup(store.Close)
	return store
}

func TestMigrateIdempotent(t *testing.T) {
	store := freshStore(t)
	ctx := context.Background()
	// Running again must be a no-op, not an error.
	require.NoError(t, store.Migrate(ctx))
}

func TestWriteSnapshotAndRead(t *testing.T) {
	store := freshStore(t)
	ctx := context.Background()

	require.NoError(t, store.UpsertCluster(ctx, "test", "localhost:9092"))
	now := time.Now().UTC().Truncate(time.Microsecond)

	snap := &models.SnapshotPayload{
		Cluster: "test",
		Brokers: []models.Broker{
			{Cluster: "test", ID: 1, Host: "h1", Port: 9092, IsController: true},
		},
		Topics: []models.Topic{
			{Cluster: "test", Name: "orders", Partitions: 2, Replication: 1},
		},
		Partitions: []models.Partition{
			{Cluster: "test", Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
			{Cluster: "test", Topic: "orders", Partition: 1, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
		},
		ConsumerGroups: []models.ConsumerGroup{
			{Cluster: "test", GroupID: "g1", State: "Stable", Members: 1},
		},
		Offsets: []models.PartitionOffset{
			{Ts: now, Cluster: "test", Topic: "orders", Partition: 0, LogStart: 0, LogEnd: 100, MessagesIn: 100},
			{Ts: now, Cluster: "test", Topic: "orders", Partition: 1, LogStart: 0, LogEnd: 50, MessagesIn: 50},
		},
		Lags: []models.ConsumerLag{
			{Ts: now, Cluster: "test", GroupID: "g1", Topic: "orders", Partition: 0, Committed: 90, LogEnd: 100, Lag: 10},
			{Ts: now, Cluster: "test", GroupID: "g1", Topic: "orders", Partition: 1, Committed: 40, LogEnd: 50, Lag: 10},
		},
		BrokerSamples: []models.BrokerSample{
			{Ts: now, Cluster: "test", BrokerID: 1, PartitionsLed: 2, Controller: true},
		},
		GroupSamples: []models.GroupStateSample{
			{Ts: now, Cluster: "test", GroupID: "g1", State: "Stable", Members: 1},
		},
	}
	require.NoError(t, store.WriteSnapshot(ctx, snap))

	brokers, err := store.ListBrokers(ctx, "test")
	require.NoError(t, err)
	require.Len(t, brokers, 1)
	require.Equal(t, int32(1), brokers[0].ID)

	topics, err := store.ListTopics(ctx, "test")
	require.NoError(t, err)
	require.Len(t, topics, 1)

	lag, err := store.LatestGroupLag(ctx, "test")
	require.NoError(t, err)
	// One (g1, orders) entry, summed lag = 20
	require.Len(t, lag, 1)
	require.Equal(t, int64(20), lag[0].Lag)

	load, err := store.PartitionLoad(ctx, "test", now.Add(-1*time.Minute))
	require.NoError(t, err)
	require.Len(t, load, 2)
	// PartitionLoad returns sorted by traffic desc, so the busiest first.
	require.Equal(t, int64(100), load[0].MessagesIn)
}

func TestUpsertOpenIncident(t *testing.T) {
	store := freshStore(t)
	ctx := context.Background()
	require.NoError(t, store.UpsertCluster(ctx, "test", ""))

	ev, _ := json.Marshal(map[string]any{"lag": 1000})
	in := models.Incident{
		Cluster: "test", Kind: models.IncidentLagSpike, Severity: models.SeverityWarning,
		Subject: "group=g1 topic=orders", Summary: "lag spike", Evidence: ev,
	}
	// First call creates it.
	out, created, err := store.UpsertOpenIncident(ctx, in)
	require.NoError(t, err)
	require.True(t, created)
	require.NotZero(t, out.ID)

	// Same subject/kind/cluster again — should update, not create.
	in.Summary = "lag spike (still happening)"
	out2, created2, err := store.UpsertOpenIncident(ctx, in)
	require.NoError(t, err)
	require.False(t, created2)
	require.Equal(t, out.ID, out2.ID)

	// Stale resolution: rewind last_seen_at via raw SQL, then call resolver.
	_, err = store.Pool().Exec(ctx,
		`UPDATE incidents SET last_seen_at = now() - INTERVAL '10 minutes' WHERE id = $1`, out.ID)
	require.NoError(t, err)
	n, err := store.ResolveStaleIncidents(ctx, "test", time.Now().Add(-1*time.Minute))
	require.NoError(t, err)
	require.Equal(t, int64(1), n)

	// Now an upsert with the same subject must create a *new* row (the old
	// one is resolved, no longer matching the partial unique index).
	out3, created3, err := store.UpsertOpenIncident(ctx, in)
	require.NoError(t, err)
	require.True(t, created3)
	require.NotEqual(t, out.ID, out3.ID)
}
