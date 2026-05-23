package detector

import (
	"time"

	"github.com/ayush-algosoft/kaflens/internal/models"
)

// healthySnapshot returns a minimal, well-formed SnapshotPayload that
// individual tests then mutate. Keeping the construction here means tests
// stay readable and don't drift apart over time.
func healthySnapshot() *models.SnapshotPayload {
	now := time.Now().UTC().Truncate(time.Second)
	return &models.SnapshotPayload{
		Cluster: "test",
		Brokers: []models.Broker{
			{Cluster: "test", ID: 1, Host: "b1", Port: 9092, IsController: true, LastSeenAt: now},
			{Cluster: "test", ID: 2, Host: "b2", Port: 9092, LastSeenAt: now},
			{Cluster: "test", ID: 3, Host: "b3", Port: 9092, LastSeenAt: now},
		},
		Topics: []models.Topic{
			{Cluster: "test", Name: "orders", Partitions: 3, Replication: 3, LastSeenAt: now},
		},
		Partitions: []models.Partition{
			{Cluster: "test", Topic: "orders", Partition: 0, Leader: 1, Replicas: []int32{1, 2, 3}, ISR: []int32{1, 2, 3}, LastSeenAt: now},
			{Cluster: "test", Topic: "orders", Partition: 1, Leader: 2, Replicas: []int32{2, 3, 1}, ISR: []int32{2, 3, 1}, LastSeenAt: now},
			{Cluster: "test", Topic: "orders", Partition: 2, Leader: 3, Replicas: []int32{3, 1, 2}, ISR: []int32{3, 1, 2}, LastSeenAt: now},
		},
		ConsumerGroups: []models.ConsumerGroup{
			{Cluster: "test", GroupID: "orders-svc", State: "Stable", Members: 3, LastSeenAt: now},
		},
		Lags: []models.ConsumerLag{
			{Ts: now, Cluster: "test", GroupID: "orders-svc", Topic: "orders", Partition: 0, Committed: 100, LogEnd: 110, Lag: 10},
			{Ts: now, Cluster: "test", GroupID: "orders-svc", Topic: "orders", Partition: 1, Committed: 200, LogEnd: 210, Lag: 10},
			{Ts: now, Cluster: "test", GroupID: "orders-svc", Topic: "orders", Partition: 2, Committed: 300, LogEnd: 310, Lag: 10},
		},
	}
}
