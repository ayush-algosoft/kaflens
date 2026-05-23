// Package pubsub wraps NATS so the rest of the codebase doesn't depend on
// the client library directly. The collector publishes Events, the api and
// detector subscribe.
//
// We use plain core NATS (no JetStream). The collector is the source of
// truth — if a subscriber misses a message, the next scrape (≤ 10s away)
// resends the full snapshot. Persistence + replay would add complexity for
// no win in this design.
package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
)

// Subject layout:
//   kaflens.events.<cluster>.snapshot   — collector emits one per scrape
//   kaflens.events.<cluster>.incident   — detector emits one per incident transition
const (
	SubjectSnapshotPrefix = "kaflens.events"
	SubSnapshot           = "snapshot"
	SubIncident           = "incident"
)

func SnapshotSubject(cluster string) string {
	return fmt.Sprintf("%s.%s.%s", SubjectSnapshotPrefix, cluster, SubSnapshot)
}

func IncidentSubject(cluster string) string {
	return fmt.Sprintf("%s.%s.%s", SubjectSnapshotPrefix, cluster, SubIncident)
}

// AllEventsSubject returns the wildcard subject for every cluster's events.
// The api uses this to push real-time updates to dashboard clients without
// hard-coding which clusters exist.
func AllEventsSubject() string { return SubjectSnapshotPrefix + ".>" }

type Client struct {
	nc *nats.Conn
}

func Connect(ctx context.Context, url string) (*Client, error) {
	opts := []nats.Option{
		nats.Name("kaflens"),
		nats.ReconnectWait(2 * time.Second),
		nats.MaxReconnects(-1),
		nats.Timeout(5 * time.Second),
	}
	var (
		nc      *nats.Conn
		err     error
		attempt int
	)
	for attempt < 10 {
		nc, err = nats.Connect(url, opts...)
		if err == nil {
			return &Client{nc: nc}, nil
		}
		attempt++
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt) * time.Second):
		}
	}
	return nil, fmt.Errorf("connect nats: %w", err)
}

func (c *Client) Close() {
	if c != nil && c.nc != nil {
		_ = c.nc.Drain()
	}
}

// Publish marshals v as JSON and emits it on subject. Errors are returned to
// the caller; we deliberately don't retry inside Publish — the next scrape
// will re-publish the next snapshot, which is a better recovery than a
// blocking retry.
func (c *Client) Publish(subject string, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	return c.nc.Publish(subject, body)
}

// Subscribe registers handler on subject. handler is invoked synchronously
// for each message in the order NATS delivered them; callers needing
// concurrency should fan out themselves.
func (c *Client) Subscribe(subject string, handler func(subject string, data []byte)) (*nats.Subscription, error) {
	return c.nc.Subscribe(subject, func(msg *nats.Msg) {
		handler(msg.Subject, msg.Data)
	})
}
