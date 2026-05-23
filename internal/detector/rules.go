package detector

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ayush-algosoft/kaflens/internal/models"
	"github.com/ayush-algosoft/kaflens/internal/storage"
)

// ---------------------------------------------------------------------------
// LagSpikeRule
//
// Fires when a (group, topic)'s current lag exceeds Multiplier × baseline,
// where baseline is the average over BaselineWindow ending just before the
// current snapshot. We require MinAbsolute lag to avoid flagging tiny topics
// where a 5× spike means lag went from 2 to 12.
// ---------------------------------------------------------------------------

type LagSpikeRule struct {
	Multiplier     float64
	MinAbsolute    int64
	BaselineWindow time.Duration
}

func (r *LagSpikeRule) Name() string { return "lag_spike" }

func (r *LagSpikeRule) Evaluate(ctx context.Context, store *storage.Store, snap *models.SnapshotPayload, now time.Time) ([]Finding, error) {
	// Aggregate current lag per (group, topic).
	type key struct{ g, t string }
	current := map[key]int64{}
	for _, l := range snap.Lags {
		k := key{l.GroupID, l.Topic}
		current[k] += l.Lag
	}
	if len(current) == 0 {
		return nil, nil
	}

	// Baselines from history. We pull all recent lag rows in one shot per
	// group to keep query count manageable.
	groups := map[string]struct{}{}
	for k := range current {
		groups[k.g] = struct{}{}
	}
	baselines := map[key]float64{}
	baselineCounts := map[key]int{}
	for g := range groups {
		rows, err := store.RecentLagForGroup(ctx, snap.Cluster, g, now.Add(-r.BaselineWindow))
		if err != nil {
			return nil, err
		}
		// Sum lag per (g, t, ts) sample, then average those sums over time.
		type tsKey struct {
			t  string
			ts time.Time
		}
		per := map[tsKey]int64{}
		for _, row := range rows {
			per[tsKey{row.Topic, row.Ts}] += row.Lag
		}
		// Group by topic to compute mean.
		topicSums := map[string]int64{}
		topicNum := map[string]int{}
		for k, v := range per {
			topicSums[k.t] += v
			topicNum[k.t]++
		}
		for topic, sum := range topicSums {
			n := topicNum[topic]
			if n == 0 {
				continue
			}
			baselines[key{g, topic}] = float64(sum) / float64(n)
			baselineCounts[key{g, topic}] = n
		}
	}

	var out []Finding
	for k, cur := range current {
		if cur < r.MinAbsolute {
			continue
		}
		base, ok := baselines[k]
		// If we have no history at all, treat anything above MinAbsolute as
		// a spike — better to flag a likely-new-issue once than to miss it.
		if !ok || baselineCounts[k] < 3 {
			base = float64(r.MinAbsolute) / r.Multiplier
		}
		if base == 0 {
			base = 1
		}
		ratio := float64(cur) / base
		if ratio < r.Multiplier {
			continue
		}

		sev := models.SeverityWarning
		if cur > 10*r.MinAbsolute || ratio > 3*r.Multiplier {
			sev = models.SeverityCritical
		}

		ev, _ := json.Marshal(map[string]any{
			"group":         k.g,
			"topic":         k.t,
			"current_lag":   cur,
			"baseline_lag":  base,
			"ratio":         ratio,
			"baseline_samples": baselineCounts[k],
			"window":        r.BaselineWindow.String(),
		})

		out = append(out, Finding{
			Kind:     models.IncidentLagSpike,
			Severity: sev,
			Subject:  fmt.Sprintf("group=%s topic=%s", k.g, k.t),
			Summary: fmt.Sprintf("Lag %d on group %q topic %q is %.1f× baseline (%.0f)",
				cur, k.g, k.t, ratio, base),
			Evidence: ev,
		})
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// RebalanceStormRule
//
// Counts rebalance events per group in a recent window. More than `Threshold`
// rebalances in `Window` is a storm.
// ---------------------------------------------------------------------------

type RebalanceStormRule struct {
	Window    time.Duration
	Threshold int
}

func (r *RebalanceStormRule) Name() string { return "rebalance_storm" }

func (r *RebalanceStormRule) Evaluate(ctx context.Context, store *storage.Store, snap *models.SnapshotPayload, now time.Time) ([]Finding, error) {
	counts, err := store.RecentRebalances(ctx, snap.Cluster, now.Add(-r.Window))
	if err != nil {
		return nil, err
	}
	var out []Finding
	for group, n := range counts {
		if n < r.Threshold {
			continue
		}
		sev := models.SeverityWarning
		if n >= 2*r.Threshold {
			sev = models.SeverityCritical
		}
		ev, _ := json.Marshal(map[string]any{
			"group":      group,
			"rebalances": n,
			"window":     r.Window.String(),
		})
		out = append(out, Finding{
			Kind:     models.IncidentRebalanceStorm,
			Severity: sev,
			Subject:  "group=" + group,
			Summary:  fmt.Sprintf("Group %q rebalanced %d times in %s", group, n, r.Window),
			Evidence: ev,
		})
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// UnderReplicatedRule
//
// Reports any partition where ISR < replicas in the current snapshot.
// Severity scales with how far the partition has fallen from its target.
// ---------------------------------------------------------------------------

type UnderReplicatedRule struct{}

func (r *UnderReplicatedRule) Name() string { return "under_replicated" }

func (r *UnderReplicatedRule) Evaluate(_ context.Context, _ *storage.Store, snap *models.SnapshotPayload, _ time.Time) ([]Finding, error) {
	var out []Finding
	for _, p := range snap.Partitions {
		if !p.UnderReplicated {
			continue
		}
		sev := models.SeverityWarning
		if len(p.ISR) <= 1 {
			sev = models.SeverityCritical
		}
		ev, _ := json.Marshal(map[string]any{
			"topic":     p.Topic,
			"partition": p.Partition,
			"replicas":  p.Replicas,
			"isr":       p.ISR,
		})
		out = append(out, Finding{
			Kind:     models.IncidentUnderReplicated,
			Severity: sev,
			Subject:  fmt.Sprintf("topic=%s partition=%d", p.Topic, p.Partition),
			Summary: fmt.Sprintf("Partition %s/%d is under-replicated (ISR=%v of replicas=%v)",
				p.Topic, p.Partition, p.ISR, p.Replicas),
			Evidence: ev,
		})
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// HotPartitionRule
//
// For each topic with partitions > 1, compare the busiest partition's traffic
// against the topic median. A SkewRatio of N means the hottest partition is
// receiving N× the median partition's traffic — almost always a partition-key
// design problem.
// ---------------------------------------------------------------------------

type HotPartitionRule struct {
	SkewRatio  float64
	MinTraffic int64 // min messages on the hot partition before we report
	Window     time.Duration
}

func (r *HotPartitionRule) Name() string { return "hot_partition" }

func (r *HotPartitionRule) Evaluate(ctx context.Context, store *storage.Store, snap *models.SnapshotPayload, now time.Time) ([]Finding, error) {
	rows, err := store.PartitionLoad(ctx, snap.Cluster, now.Add(-r.Window))
	if err != nil {
		return nil, err
	}
	byTopic := map[string][]storage.PartitionLoad{}
	for _, row := range rows {
		byTopic[row.Topic] = append(byTopic[row.Topic], row)
	}
	var out []Finding
	for topic, loads := range byTopic {
		if len(loads) < 2 {
			continue
		}
		// loads come from the store sorted by messages desc.
		hot := loads[0]
		if hot.MessagesIn < r.MinTraffic {
			continue
		}
		// Median of the *non-hot* partitions.
		others := make([]int64, 0, len(loads)-1)
		for _, l := range loads[1:] {
			others = append(others, l.MessagesIn)
		}
		median := medianInt64(others)
		if median <= 0 {
			median = 1
		}
		ratio := float64(hot.MessagesIn) / float64(median)
		if ratio < r.SkewRatio {
			continue
		}
		sev := models.SeverityWarning
		if ratio >= 2*r.SkewRatio {
			sev = models.SeverityCritical
		}
		ev, _ := json.Marshal(map[string]any{
			"topic":         topic,
			"hot_partition": hot.Partition,
			"hot_messages":  hot.MessagesIn,
			"median":        median,
			"ratio":         ratio,
			"window":        r.Window.String(),
		})
		out = append(out, Finding{
			Kind:     models.IncidentHotPartition,
			Severity: sev,
			Subject:  fmt.Sprintf("topic=%s partition=%d", topic, hot.Partition),
			Summary: fmt.Sprintf("Topic %q partition %d carries %.1f× the median partition's traffic (%d vs %d in %s)",
				topic, hot.Partition, ratio, hot.MessagesIn, median, r.Window),
			Evidence: ev,
		})
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// ThroughputCollapseRule
//
// Fires when a topic's current throughput in the recent Window is below
// DropRatio × baseline (over BaselineWindow). Baseline must exceed
// MinBaseline messages to avoid waking us up over topics that barely move.
// ---------------------------------------------------------------------------

type ThroughputCollapseRule struct {
	Window         time.Duration
	BaselineWindow time.Duration
	DropRatio      float64
	MinBaseline    int64
}

func (r *ThroughputCollapseRule) Name() string { return "throughput_collapse" }

func (r *ThroughputCollapseRule) Evaluate(ctx context.Context, store *storage.Store, snap *models.SnapshotPayload, now time.Time) ([]Finding, error) {
	recent, err := store.PartitionLoad(ctx, snap.Cluster, now.Add(-r.Window))
	if err != nil {
		return nil, err
	}
	baseline, err := store.PartitionLoad(ctx, snap.Cluster, now.Add(-r.BaselineWindow))
	if err != nil {
		return nil, err
	}
	recentByTopic := sumByTopic(recent)
	baseByTopic := sumByTopic(baseline)

	var out []Finding
	for topic, base := range baseByTopic {
		if base < r.MinBaseline {
			continue
		}
		recentN := recentByTopic[topic]
		// Normalize: baseline window is longer, so scale baseline down to
		// the recent window's duration before comparing.
		expected := float64(base) * (float64(r.Window) / float64(r.BaselineWindow))
		if expected == 0 {
			continue
		}
		ratio := float64(recentN) / expected
		if ratio >= r.DropRatio {
			continue
		}
		sev := models.SeverityWarning
		if ratio < r.DropRatio/2 {
			sev = models.SeverityCritical
		}
		ev, _ := json.Marshal(map[string]any{
			"topic":          topic,
			"recent_msgs":    recentN,
			"baseline_msgs":  base,
			"expected_recent": expected,
			"ratio":           ratio,
			"window":          r.Window.String(),
			"baseline_window": r.BaselineWindow.String(),
		})
		out = append(out, Finding{
			Kind:     models.IncidentThroughputCollapse,
			Severity: sev,
			Subject:  "topic=" + topic,
			Summary: fmt.Sprintf("Topic %q throughput collapsed to %.0f%% of recent baseline (%d vs %.0f expected in %s)",
				topic, ratio*100, recentN, expected, r.Window),
			Evidence: ev,
		})
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// internal helpers
// ---------------------------------------------------------------------------

func sumByTopic(rows []storage.PartitionLoad) map[string]int64 {
	out := map[string]int64{}
	for _, r := range rows {
		out[r.Topic] += r.MessagesIn
	}
	return out
}

func medianInt64(xs []int64) int64 {
	if len(xs) == 0 {
		return 0
	}
	// small n; insertion sort is fine, avoids importing sort.
	sorted := append([]int64(nil), xs...)
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && sorted[j-1] > sorted[j]; j-- {
			sorted[j-1], sorted[j] = sorted[j], sorted[j-1]
		}
	}
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}
