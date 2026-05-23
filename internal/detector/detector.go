// Package detector turns collector snapshots into Incident rows.
//
// Each Rule is a small, independently-testable function that examines the
// current SnapshotPayload (plus history from the store) and returns zero or
// more findings. The detector:
//
//   1. Subscribes to NATS "snapshot" events from the collector.
//   2. On each snapshot, runs every Rule.
//   3. Upserts findings into the incidents table. Repeating findings refresh
//      the existing open incident's last_seen_at instead of creating duplicates.
//   4. Periodically resolves incidents whose last_seen_at has aged past the
//      configured threshold — i.e., the underlying condition has cleared.
package detector

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.uber.org/zap"

	"github.com/ayush-algosoft/kaflens/internal/models"
	"github.com/ayush-algosoft/kaflens/internal/pubsub"
	"github.com/ayush-algosoft/kaflens/internal/storage"
)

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
	Kind     string // one of the models.Incident* constants
	Severity string // one of the models.Severity* constants
	Subject  string // grouping key; one open incident per (kind, subject)
	Summary  string
	Evidence json.RawMessage
}

type Detector struct {
	cluster       string
	store         *storage.Store
	bus           *pubsub.Client
	log           *zap.Logger
	metrics       *Metrics
	rules         []Rule
	resolveAfter  time.Duration
	resolveTicker time.Duration
}

func New(cluster string, store *storage.Store, bus *pubsub.Client, log *zap.Logger, metrics *Metrics, resolveAfter time.Duration) *Detector {
	return &Detector{
		cluster:       cluster,
		store:         store,
		bus:           bus,
		log:           log,
		metrics:       metrics,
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
				d.metrics.IncidentsResolved.Add(float64(n))
			}
		}
	}
}

func (d *Detector) onSnapshot(ctx context.Context, snap *models.SnapshotPayload, ts time.Time) {
	for _, rule := range d.rules {
		findings, err := rule.Evaluate(ctx, d.store, snap, ts)
		if err != nil {
			d.log.Warn("rule eval", zap.String("rule", rule.Name()), zap.Error(err))
			d.metrics.RuleErrors.WithLabelValues(rule.Name()).Inc()
			continue
		}
		for _, f := range findings {
			out, created, err := d.store.UpsertOpenIncident(ctx, models.Incident{
				Cluster:    d.cluster,
				Kind:       f.Kind,
				Severity:   f.Severity,
				Subject:    f.Subject,
				Summary:    f.Summary,
				Evidence:   f.Evidence,
				OpenedAt:   ts,
				LastSeenAt: ts,
			})
			if err != nil {
				d.log.Warn("upsert incident", zap.Error(err))
				continue
			}
			if !created {
				continue
			}
			d.log.Info("incident opened",
				zap.String("kind", out.Kind),
				zap.String("severity", out.Severity),
				zap.String("subject", out.Subject))
			d.metrics.IncidentsOpened.WithLabelValues(rule.Name()).Inc()

			payload, _ := json.Marshal(out)
			if err := d.bus.Publish(pubsub.IncidentSubject(d.cluster), models.Event{
				Type: "incident", Cluster: d.cluster, Ts: ts, Payload: payload,
			}); err != nil {
				d.log.Warn("publish incident", zap.Error(err))
			}
		}
	}
}
