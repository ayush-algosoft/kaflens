// Package detector turns time-series metrics into Incident rows.
//
// Each Rule is a small, independently-testable function that examines the
// current SnapshotPayload (plus history from the store) and returns zero or
// more proposed incidents. The detector loop:
//
//   1. Subscribes to NATS "snapshot" events from the collector.
//   2. On each snapshot, runs every Rule.
//   3. UpsertOpenIncident-s any findings. Repeating findings refresh the
//      existing open incident's last_seen_at rather than creating duplicates.
//   4. Periodically resolves incidents whose last_seen_at has aged past the
//      configured threshold — i.e., the condition has cleared.
//
// All rules are pure functions of (snapshot, store, time). The split makes
// them easy to unit-test against fixtures without spinning Kafka up.
package detector

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.uber.org/zap"

	"github.com/kaflens/kaflens/internal/models"
	"github.com/kaflens/kaflens/internal/pubsub"
	"github.com/kaflens/kaflens/internal/storage"
)

type Detector struct {
	cluster        string
	store          *storage.Store
	bus            *pubsub.Client
	log            *zap.Logger
	rules          []Rule
	resolveAfter   time.Duration
	resolveTicker  time.Duration
	Metrics        *Metrics
}

// Rule examines one snapshot and may return zero or more findings.
// Implementations should be cheap; the detector loop runs every rule
// for every snapshot.
type Rule interface {
	Name() string
	Evaluate(ctx context.Context, store *storage.Store, snap *models.SnapshotPayload, now time.Time) ([]Finding, error)
}

// Finding is a Rule's output shape. The detector translates it into an
// Incident upsert.
type Finding struct {
	Kind     string          // models.Incident*
	Severity string          // models.Severity*
	Subject  string          // grouping key; one open incident per subject+kind
	Summary  string
	Evidence json.RawMessage
}

func New(cluster string, store *storage.Store, bus *pubsub.Client, log *zap.Logger, resolveAfter time.Duration) *Detector {
	return &Detector{
		cluster:       cluster,
		store:         store,
		bus:           bus,
		log:           log,
		resolveAfter:  resolveAfter,
		resolveTicker: 30 * time.Second,
		rules: []Rule{
			&LagSpikeRule{Multiplier: 5, MinAbsolute: 1000, BaselineWindow: 5 * time.Minute},
			&RebalanceStormRule{Window: 5 * time.Minute, Threshold: 3},
			&UnderReplicatedRule{},
			&HotPartitionRule{SkewRatio: 4.0, MinTraffic: 200, Window: 2 * time.Minute},
			&ThroughputCollapseRule{Window: 2 * time.Minute, BaselineWindow: 10 * time.Minute, DropRatio: 0.2, MinBaseline: 50},
		},
	}
}

// Run subscribes to snapshots and runs the rules until ctx is canceled.
func (d *Detector) Run(ctx context.Context) error {
	sub, err := d.bus.Subscribe(pubsub.SnapshotSubject(d.cluster), func(_ string, data []byte) {
		var evt models.Event
		if err := json.Unmarshal(data, &evt); err != nil {
			d.log.Warn("decode event", zap.Error(err))
			return
		}
		if evt.Type != "snapshot" {
			return
		}
		var snap models.SnapshotPayload
		if err := json.Unmarshal(evt.Payload, &snap); err != nil {
			d.log.Warn("decode snapshot", zap.Error(err))
			return
		}
		d.onSnapshot(ctx, &snap, evt.Ts)
	})
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	defer func() { _ = sub.Unsubscribe() }()

	resolveT := time.NewTicker(d.resolveTicker)
	defer resolveT.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-resolveT.C:
			n, err := d.store.ResolveStaleIncidents(ctx, d.cluster, time.Now().UTC().Add(-d.resolveAfter))
			if err != nil {
				d.log.Warn("resolve stale", zap.Error(err))
				continue
			}
			if n > 0 {
				d.log.Info("resolved stale incidents", zap.Int64("n", n))
				if d.Metrics != nil {
					d.Metrics.IncidentsResolved.Add(float64(n))
				}
			}
		}
	}
}

func (d *Detector) onSnapshot(ctx context.Context, snap *models.SnapshotPayload, ts time.Time) {
	for _, rule := range d.rules {
		findings, err := rule.Evaluate(ctx, d.store, snap, ts)
		if err != nil {
			d.log.Warn("rule eval", zap.String("rule", rule.Name()), zap.Error(err))
			if d.Metrics != nil {
				d.Metrics.RuleErrors.WithLabelValues(rule.Name()).Inc()
			}
			continue
		}
		for _, f := range findings {
			incident := models.Incident{
				Cluster:    d.cluster,
				Kind:       f.Kind,
				Severity:   f.Severity,
				Subject:    f.Subject,
				Summary:    f.Summary,
				Evidence:   f.Evidence,
				OpenedAt:   ts,
				LastSeenAt: ts,
			}
			out, created, err := d.store.UpsertOpenIncident(ctx, incident)
			if err != nil {
				d.log.Warn("upsert incident", zap.Error(err))
				continue
			}
			if created {
				d.log.Info("incident opened",
					zap.String("kind", out.Kind),
					zap.String("severity", out.Severity),
					zap.String("subject", out.Subject))
				if d.Metrics != nil {
					d.Metrics.IncidentsOpened.WithLabelValues(rule.Name()).Inc()
				}

				// Publish a notification event so the api can push it live.
				payload, _ := json.Marshal(out)
				evt := models.Event{
					Type:    "incident",
					Cluster: d.cluster,
					Ts:      ts,
					Payload: payload,
				}
				if err := d.bus.Publish(pubsub.IncidentSubject(d.cluster), evt); err != nil {
					d.log.Warn("publish incident", zap.Error(err))
				}
			}
		}
	}
}
