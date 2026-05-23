package detector

import (
	"context"
	"testing"
)

func TestMedianInt64(t *testing.T) {
	cases := []struct {
		in   []int64
		want int64
	}{
		{nil, 0},
		{[]int64{}, 0},
		{[]int64{7}, 7},
		{[]int64{1, 3, 2}, 2},
		{[]int64{4, 1, 3, 2}, 2}, // (2+3)/2 = 2 (integer div)
		{[]int64{100, 1, 2, 3, 4}, 3},
	}
	for _, c := range cases {
		got := medianInt64(c.in)
		if got != c.want {
			t.Errorf("medianInt64(%v) = %d, want %d", c.in, got, c.want)
		}
	}
}

func TestUnderReplicatedRule(t *testing.T) {
	// We construct a snapshot with one healthy and two unhealthy partitions.
	rule := &UnderReplicatedRule{}
	snap := healthySnapshot()
	snap.Partitions[1].UnderReplicated = true
	snap.Partitions[1].ISR = []int32{1}            // ISR=1 -> critical
	snap.Partitions[2].UnderReplicated = true
	snap.Partitions[2].ISR = []int32{1, 2}         // ISR=2 (of 3) -> warning

	findings, err := rule.Evaluate(context.Background(), nil, snap, snap.Brokers[0].LastSeenAt)
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if len(findings) != 2 {
		t.Fatalf("want 2 findings, got %d", len(findings))
	}
	var sawCritical, sawWarning bool
	for _, f := range findings {
		switch f.Severity {
		case "critical":
			sawCritical = true
		case "warning":
			sawWarning = true
		}
	}
	if !sawCritical || !sawWarning {
		t.Errorf("expected one critical + one warning, got %+v", findings)
	}
}
