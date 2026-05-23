// Package collector turns one Kafka scrape per interval into a SnapshotPayload,
// persists it to TimescaleDB, and publishes it on NATS for live consumers.
//
// Two invariants worth keeping in mind:
//
//   1. We always treat the scrape's wall-clock at start-of-poll as the
//      timestamp for every row in that scrape. This makes the time-series
//      cleanly aligned across topics/partitions even though the metadata
//      RPCs return at different moments.
//
//   2. messages_in is a *delta* against the previous scrape's log_end. The
//      first scrape after process start has no previous baseline, so we
//      record messages_in=0 for that scrape rather than the absolute offset
//      (which would produce a giant fake spike on the dashboard).
package collector

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/kaflens/kaflens/internal/kafka"
	"github.com/kaflens/kaflens/internal/models"
	"github.com/kaflens/kaflens/internal/pubsub"
	"github.com/kaflens/kaflens/internal/storage"
)

type Collector struct {
	cluster string
	scraper kafka.Scraper
	store   *storage.Store
	bus     *pubsub.Client
	log     *zap.Logger

	// previous scrape's per-partition log_end. Used to compute messages_in.
	prevEndMu sync.Mutex
	prevEnd   map[partitionKey]int64

	// previous per-group state, for rebalance detection.
	prevGroupStateMu sync.Mutex
	prevGroupState   map[string]string

	// Metrics — wired up by the constructor's parent (cmd/collector).
	Metrics *Metrics
}

type partitionKey struct {
	topic     string
	partition int32
}

func New(cluster string, scraper kafka.Scraper, store *storage.Store, bus *pubsub.Client, log *zap.Logger) *Collector {
	return &Collector{
		cluster:        cluster,
		scraper:        scraper,
		store:          store,
		bus:            bus,
		log:            log,
		prevEnd:        make(map[partitionKey]int64),
		prevGroupState: make(map[string]string),
	}
}

// Run scrapes on a ticker until ctx is canceled. The first scrape runs
// immediately so the dashboard isn't blank for `interval` seconds on startup.
func (c *Collector) Run(ctx context.Context, interval time.Duration) error {
	// First poll, immediate.
	if err := c.pollOnce(ctx); err != nil {
		c.log.Error("initial scrape failed", zap.Error(err))
	}

	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if err := c.pollOnce(ctx); err != nil {
				c.log.Error("scrape failed", zap.Error(err))
				if c.Metrics != nil {
					c.Metrics.ScrapeErrors.Inc()
				}
				continue
			}
			if c.Metrics != nil {
				c.Metrics.ScrapesOK.Inc()
			}
		}
	}
}

func (c *Collector) pollOnce(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()

	start := time.Now().UTC()

	// Re-upsert the cluster row on every poll. It's cheap (idempotent ON
	// CONFLICT) and means we self-heal if the row ever disappears — e.g., a
	// truncate during test runs, or restoring from an older DB backup.
	if err := c.store.UpsertCluster(ctx, c.cluster, ""); err != nil {
		return fmt.Errorf("upsert cluster: %w", err)
	}

	snap, err := c.buildSnapshot(ctx, start)
	if err != nil {
		return err
	}

	if err := c.store.WriteSnapshot(ctx, snap); err != nil {
		return fmt.Errorf("write snapshot: %w", err)
	}

	evt := models.Event{
		Type:    "snapshot",
		Cluster: c.cluster,
		Ts:      start,
	}
	// We deliberately keep the NATS payload light — large snapshots can stress
	// subscribers. The api re-reads detail from Postgres on demand.
	light := lightSnapshot(snap)
	body, err := jsonEncode(light)
	if err != nil {
		return err
	}
	evt.Payload = body

	if err := c.bus.Publish(pubsub.SnapshotSubject(c.cluster), evt); err != nil {
		c.log.Warn("publish snapshot", zap.Error(err))
	}

	c.log.Debug("scrape ok",
		zap.Int("brokers", len(snap.Brokers)),
		zap.Int("topics", len(snap.Topics)),
		zap.Int("partitions", len(snap.Partitions)),
		zap.Int("groups", len(snap.ConsumerGroups)),
		zap.Int("lag_rows", len(snap.Lags)),
		zap.Duration("elapsed", time.Since(start)),
	)
	if c.Metrics != nil {
		c.Metrics.LastScrapeSeconds.Set(time.Since(start).Seconds())
		c.Metrics.LastScrapeUnix.Set(float64(time.Now().Unix()))
	}
	return nil
}

func (c *Collector) buildSnapshot(ctx context.Context, ts time.Time) (*models.SnapshotPayload, error) {
	brokers, err := c.scraper.Brokers(ctx)
	if err != nil {
		return nil, fmt.Errorf("brokers: %w", err)
	}

	topics, partitions, err := c.scraper.Topics(ctx)
	if err != nil {
		return nil, fmt.Errorf("topics: %w", err)
	}

	// Build topic name list for the offset RPCs.
	topicNames := make([]string, 0, len(topics))
	for _, t := range topics {
		if t.Internal {
			continue
		}
		topicNames = append(topicNames, t.Name)
	}

	endOffsets, err := c.scraper.LogEndOffsets(ctx, topicNames)
	if err != nil {
		return nil, fmt.Errorf("end offsets: %w", err)
	}
	startOffsets, err := c.scraper.LogStartOffsets(ctx, topicNames)
	if err != nil {
		return nil, fmt.Errorf("start offsets: %w", err)
	}

	groups, err := c.scraper.ConsumerGroups(ctx)
	if err != nil {
		return nil, fmt.Errorf("consumer groups: %w", err)
	}

	// Per-partition offset samples + messages_in delta.
	c.prevEndMu.Lock()
	defer c.prevEndMu.Unlock()
	offsetRows := make([]models.PartitionOffset, 0, len(endOffsets))
	for tp, end := range endOffsets {
		startOff := startOffsets[tp]
		key := partitionKey{topic: tp.Topic, partition: tp.Partition}
		var delta int64
		if prev, ok := c.prevEnd[key]; ok {
			d := end - prev
			if d > 0 {
				delta = d
			}
		}
		c.prevEnd[key] = end
		offsetRows = append(offsetRows, models.PartitionOffset{
			Ts:         ts,
			Cluster:    c.cluster,
			Topic:      tp.Topic,
			Partition:  tp.Partition,
			LogStart:   startOff,
			LogEnd:     end,
			MessagesIn: delta,
		})
	}

	// Lag per group.
	var lagRows []models.ConsumerLag
	for _, g := range groups {
		// Skip groups with no committed offsets (e.g., empty).
		offs, err := c.scraper.ConsumerGroupOffsets(ctx, g.GroupID)
		if err != nil {
			c.log.Warn("group offsets",
				zap.String("group", g.GroupID), zap.Error(err))
			continue
		}
		for tp, committed := range offs {
			end, ok := endOffsets[tp]
			if !ok {
				// Topic exists in commit log but not in current metadata
				// (rare — likely just-deleted). Skip rather than emit garbage.
				continue
			}
			lag := end - committed
			if lag < 0 {
				lag = 0
			}
			lagRows = append(lagRows, models.ConsumerLag{
				Ts:        ts,
				Cluster:   c.cluster,
				GroupID:   g.GroupID,
				Topic:     tp.Topic,
				Partition: tp.Partition,
				Committed: committed,
				LogEnd:    end,
				Lag:       lag,
			})
		}
	}

	// Per-broker derived metrics.
	leaderCount := map[int32]int32{}
	underRepCount := map[int32]int32{}
	for _, p := range partitions {
		leaderCount[p.Leader]++
		if p.UnderReplicated {
			for _, r := range p.Replicas {
				underRepCount[r]++
			}
		}
	}
	brokerSamples := make([]models.BrokerSample, 0, len(brokers))
	for _, b := range brokers {
		brokerSamples = append(brokerSamples, models.BrokerSample{
			Ts:              ts,
			Cluster:         c.cluster,
			BrokerID:        b.ID,
			PartitionsLed:   leaderCount[b.ID],
			UnderReplicated: underRepCount[b.ID],
			Controller:      b.IsController,
		})
	}

	// Per-group state samples, with rebalance edge detection.
	c.prevGroupStateMu.Lock()
	defer c.prevGroupStateMu.Unlock()
	groupSamples := make([]models.GroupStateSample, 0, len(groups))
	for _, g := range groups {
		prev := c.prevGroupState[g.GroupID]
		// franz-go reports states like "Stable", "PreparingRebalance",
		// "CompletingRebalance", "Empty", "Dead". A transition *into*
		// PreparingRebalance is what we treat as a rebalance event.
		rebalanced := prev != "" && prev != g.State && g.State == "PreparingRebalance"
		c.prevGroupState[g.GroupID] = g.State
		groupSamples = append(groupSamples, models.GroupStateSample{
			Ts:         ts,
			Cluster:    c.cluster,
			GroupID:    g.GroupID,
			State:      g.State,
			Members:    g.Members,
			Rebalanced: rebalanced,
		})
	}

	return &models.SnapshotPayload{
		Cluster:        c.cluster,
		Brokers:        brokers,
		Topics:         topics,
		Partitions:     partitions,
		ConsumerGroups: groups,
		Offsets:        offsetRows,
		Lags:           lagRows,
		BrokerSamples:  brokerSamples,
		GroupSamples:   groupSamples,
	}, nil
}

// lightSnapshot strips the bulkiest field — per-partition offsets — when
// publishing to NATS. WebSocket clients consume the lighter shape; detailed
// drill-down comes from the api's REST endpoints.
func lightSnapshot(s *models.SnapshotPayload) *models.SnapshotPayload {
	cp := *s
	cp.Offsets = nil
	return &cp
}
