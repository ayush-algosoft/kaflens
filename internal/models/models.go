// Package models holds the small set of cross-package domain types that the
// storage, collector, api, and detector layers all need to agree on.
//
// We intentionally keep this package free of dependencies — it should be cheap
// to import from anywhere without pulling in Kafka, Postgres, or NATS clients.
package models

import (
	"encoding/json"
	"time"
)

type Broker struct {
	Cluster      string    `json:"cluster"`
	ID           int32     `json:"broker_id"`
	Host         string    `json:"host"`
	Port         int32     `json:"port"`
	Rack         string    `json:"rack,omitempty"`
	IsController bool      `json:"is_controller"`
	LastSeenAt   time.Time `json:"last_seen_at"`
}

type Topic struct {
	Cluster     string    `json:"cluster"`
	Name        string    `json:"topic"`
	Partitions  int32     `json:"partitions"`
	Replication int32     `json:"replication"`
	Internal    bool      `json:"internal"`
	LastSeenAt  time.Time `json:"last_seen_at"`
}

type Partition struct {
	Cluster         string    `json:"cluster"`
	Topic           string    `json:"topic"`
	Partition       int32     `json:"partition"`
	Leader          int32     `json:"leader"`
	Replicas        []int32   `json:"replicas"`
	ISR             []int32   `json:"isr"`
	UnderReplicated bool      `json:"under_replicated"`
	LastSeenAt      time.Time `json:"last_seen_at"`
}

type ConsumerGroup struct {
	Cluster    string    `json:"cluster"`
	GroupID    string    `json:"group_id"`
	State      string    `json:"state"`
	Protocol   string    `json:"protocol,omitempty"`
	Members    int32     `json:"members"`
	LastSeenAt time.Time `json:"last_seen_at"`
}

// PartitionOffset is a single sample of a partition's log endpoints.
// MessagesIn is the delta against the previous sample (or 0 on the first one).
type PartitionOffset struct {
	Ts         time.Time `json:"ts"`
	Cluster    string    `json:"cluster"`
	Topic      string    `json:"topic"`
	Partition  int32     `json:"partition"`
	LogStart   int64     `json:"log_start"`
	LogEnd     int64     `json:"log_end"`
	MessagesIn int64     `json:"messages_in"`
}

type ConsumerLag struct {
	Ts        time.Time `json:"ts"`
	Cluster   string    `json:"cluster"`
	GroupID   string    `json:"group_id"`
	Topic     string    `json:"topic"`
	Partition int32     `json:"partition"`
	Committed int64     `json:"committed"`
	LogEnd    int64     `json:"log_end"`
	Lag       int64     `json:"lag"`
}

type BrokerSample struct {
	Ts              time.Time `json:"ts"`
	Cluster         string    `json:"cluster"`
	BrokerID        int32     `json:"broker_id"`
	PartitionsLed   int32     `json:"partitions_led"`
	UnderReplicated int32     `json:"under_replicated"`
	ISRShrinksDelta int32     `json:"isr_shrinks_delta"`
	Controller      bool      `json:"controller"`
}

type GroupStateSample struct {
	Ts         time.Time `json:"ts"`
	Cluster    string    `json:"cluster"`
	GroupID    string    `json:"group_id"`
	State      string    `json:"state"`
	Members    int32     `json:"members"`
	Rebalanced bool      `json:"rebalanced"`
}

// Incident kinds — kept as untyped string constants so they can flow through
// JSON, SQL, and HTTP without conversion ceremony.
const (
	IncidentLagSpike            = "lag_spike"
	IncidentRebalanceStorm      = "rebalance_storm"
	IncidentISRShrink           = "isr_shrink"
	IncidentHotPartition        = "hot_partition"
	IncidentThroughputCollapse  = "throughput_collapse"
	IncidentUnderReplicated     = "under_replicated"
)

const (
	SeverityInfo     = "info"
	SeverityWarning  = "warning"
	SeverityCritical = "critical"
)

const (
	IncidentOpen         = "open"
	IncidentAcknowledged = "acknowledged"
	IncidentResolved     = "resolved"
)

type Incident struct {
	ID         int64           `json:"id"`
	Cluster    string          `json:"cluster"`
	Kind       string          `json:"kind"`
	Severity   string          `json:"severity"`
	Subject    string          `json:"subject"`
	Summary    string          `json:"summary"`
	Evidence   json.RawMessage `json:"evidence,omitempty"`
	Status     string          `json:"status"`
	OpenedAt   time.Time       `json:"opened_at"`
	LastSeenAt time.Time       `json:"last_seen_at"`
	ResolvedAt *time.Time      `json:"resolved_at,omitempty"`
}

// Event is what the collector publishes on NATS for each successful scrape.
// The api service forwards Events to WebSocket clients; the detector
// subscribes to derive incidents.
type Event struct {
	Type      string          `json:"type"` // snapshot | incident
	Cluster   string          `json:"cluster"`
	Ts        time.Time       `json:"ts"`
	Payload   json.RawMessage `json:"payload"`
}

// SnapshotPayload is the body of a "snapshot" Event. It carries one full
// scrape so downstream consumers don't have to query the DB to react.
type SnapshotPayload struct {
	Cluster        string             `json:"cluster"`
	Brokers        []Broker           `json:"brokers"`
	Topics         []Topic            `json:"topics"`
	Partitions     []Partition        `json:"partitions"`
	ConsumerGroups []ConsumerGroup    `json:"consumer_groups"`
	Offsets        []PartitionOffset  `json:"offsets"`
	Lags           []ConsumerLag      `json:"lags"`
	BrokerSamples  []BrokerSample     `json:"broker_samples"`
	GroupSamples   []GroupStateSample `json:"group_samples"`
}
