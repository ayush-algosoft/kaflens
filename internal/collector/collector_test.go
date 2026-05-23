package collector

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/kaflens/kaflens/internal/kafka"
	"github.com/kaflens/kaflens/internal/models"
)

// fakeScraper lets us drive buildSnapshot without a real Kafka cluster.
// Each call to a method returns the canned value for the current "step".
type fakeScraper struct {
	steps   []scrapeStep
	current int
}

type scrapeStep struct {
	brokers       []models.Broker
	topics        []models.Topic
	partitions    []models.Partition
	groups        []models.ConsumerGroup
	endOffsets    map[string]map[int32]int64 // topic -> partition -> end
	startOffsets  map[string]map[int32]int64
	groupOffsets  map[string]map[string]map[int32]int64 // group -> topic -> partition -> offset
}

func (f *fakeScraper) step() scrapeStep { return f.steps[f.current] }

func (f *fakeScraper) ClusterID(ctx context.Context) (string, int32, error) { return "test", 1, nil }
func (f *fakeScraper) Brokers(ctx context.Context) ([]models.Broker, error) {
	return f.step().brokers, nil
}
func (f *fakeScraper) Topics(ctx context.Context) ([]models.Topic, []models.Partition, error) {
	return f.step().topics, f.step().partitions, nil
}
func (f *fakeScraper) LogEndOffsets(ctx context.Context, _ []string) (map[kafka.TopicPartition]int64, error) {
	out := map[kafka.TopicPartition]int64{}
	for t, ps := range f.step().endOffsets {
		for p, off := range ps {
			out[kafka.TP(t, p)] = off
		}
	}
	return out, nil
}
func (f *fakeScraper) LogStartOffsets(ctx context.Context, _ []string) (map[kafka.TopicPartition]int64, error) {
	out := map[kafka.TopicPartition]int64{}
	for t, ps := range f.step().startOffsets {
		for p, off := range ps {
			out[kafka.TP(t, p)] = off
		}
	}
	return out, nil
}
func (f *fakeScraper) ConsumerGroups(ctx context.Context) ([]models.ConsumerGroup, error) {
	return f.step().groups, nil
}
func (f *fakeScraper) ConsumerGroupOffsets(ctx context.Context, group string) (map[kafka.TopicPartition]int64, error) {
	out := map[kafka.TopicPartition]int64{}
	if topics, ok := f.step().groupOffsets[group]; ok {
		for t, ps := range topics {
			for p, off := range ps {
				out[kafka.TP(t, p)] = off
			}
		}
	}
	return out, nil
}
func (f *fakeScraper) Close() {}

func TestBuildSnapshot_MessagesInDelta(t *testing.T) {
	// Step 1: log_end = 100. messages_in must be 0 (no prior baseline).
	// Step 2: log_end = 250. messages_in must be 150.
	// Step 3: log_end = 240 (impossible in practice — segment deletion).
	//         messages_in must be 0 (negative deltas are clamped).
	scraper := &fakeScraper{
		steps: []scrapeStep{
			{
				brokers: []models.Broker{{Cluster: "test", ID: 1, Host: "h", Port: 9092, IsController: true}},
				topics:  []models.Topic{{Cluster: "test", Name: "orders", Partitions: 1, Replication: 1}},
				partitions: []models.Partition{
					{Cluster: "test", Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
				},
				groups:       nil,
				endOffsets:   map[string]map[int32]int64{"orders": {0: 100}},
				startOffsets: map[string]map[int32]int64{"orders": {0: 0}},
			},
			{
				brokers: []models.Broker{{Cluster: "test", ID: 1, Host: "h", Port: 9092, IsController: true}},
				topics:  []models.Topic{{Cluster: "test", Name: "orders", Partitions: 1, Replication: 1}},
				partitions: []models.Partition{
					{Cluster: "test", Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
				},
				endOffsets:   map[string]map[int32]int64{"orders": {0: 250}},
				startOffsets: map[string]map[int32]int64{"orders": {0: 0}},
			},
			{
				brokers: []models.Broker{{Cluster: "test", ID: 1, Host: "h", Port: 9092, IsController: true}},
				topics:  []models.Topic{{Cluster: "test", Name: "orders", Partitions: 1, Replication: 1}},
				partitions: []models.Partition{
					{Cluster: "test", Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
				},
				endOffsets:   map[string]map[int32]int64{"orders": {0: 240}},
				startOffsets: map[string]map[int32]int64{"orders": {0: 0}},
			},
		},
	}

	c := &Collector{
		cluster:        "test",
		scraper:        scraper,
		log:            zaptest.NewLogger(t),
		prevEnd:        map[partitionKey]int64{},
		prevGroupState: map[string]string{},
	}
	ctx := context.Background()

	// step 1
	scraper.current = 0
	snap, err := c.buildSnapshot(ctx, time.Now())
	require.NoError(t, err)
	require.Len(t, snap.Offsets, 1)
	require.EqualValues(t, 0, snap.Offsets[0].MessagesIn)

	// step 2
	scraper.current = 1
	snap, err = c.buildSnapshot(ctx, time.Now())
	require.NoError(t, err)
	require.EqualValues(t, 150, snap.Offsets[0].MessagesIn)

	// step 3 — negative delta is clamped to 0
	scraper.current = 2
	snap, err = c.buildSnapshot(ctx, time.Now())
	require.NoError(t, err)
	require.EqualValues(t, 0, snap.Offsets[0].MessagesIn)
}

func TestBuildSnapshot_RebalanceEdge(t *testing.T) {
	// Group transitions: <unseen> -> Stable -> PreparingRebalance -> Stable.
	// Only the second transition should set Rebalanced=true.
	mk := func(state string) scrapeStep {
		return scrapeStep{
			brokers: []models.Broker{{Cluster: "test", ID: 1, Host: "h", Port: 9092, IsController: true}},
			topics:  []models.Topic{{Cluster: "test", Name: "orders", Partitions: 1, Replication: 1}},
			partitions: []models.Partition{
				{Cluster: "test", Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
			},
			groups:       []models.ConsumerGroup{{Cluster: "test", GroupID: "g1", State: state, Members: 1}},
			endOffsets:   map[string]map[int32]int64{"orders": {0: 100}},
			startOffsets: map[string]map[int32]int64{"orders": {0: 0}},
			groupOffsets: map[string]map[string]map[int32]int64{
				"g1": {"orders": {0: 90}},
			},
		}
	}
	scraper := &fakeScraper{steps: []scrapeStep{mk("Stable"), mk("PreparingRebalance"), mk("Stable")}}
	c := &Collector{
		cluster: "test", scraper: scraper, log: zaptest.NewLogger(t),
		prevEnd: map[partitionKey]int64{}, prevGroupState: map[string]string{},
	}

	wantRebalanced := []bool{false, true, false}
	for i, want := range wantRebalanced {
		scraper.current = i
		snap, err := c.buildSnapshot(context.Background(), time.Now())
		require.NoError(t, err)
		require.Len(t, snap.GroupSamples, 1)
		require.Equal(t, want, snap.GroupSamples[0].Rebalanced, "step %d", i)
	}
}
