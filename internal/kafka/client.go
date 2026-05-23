// Package kafka wraps franz-go's admin client with the small subset of
// operations the collector needs. Keeping this thin layer in place lets us
// test the collector against an interface (Scraper) instead of a real
// franz-go client.
package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kaflens/kaflens/internal/models"
)

// Scraper is what the collector calls. Implemented by *AdminClient against a
// real cluster; tests can plug in a fake.
type Scraper interface {
	ClusterID(ctx context.Context) (string, int32, error) // cluster id + controller broker id
	Brokers(ctx context.Context) ([]models.Broker, error)
	Topics(ctx context.Context) ([]models.Topic, []models.Partition, error)
	LogEndOffsets(ctx context.Context, topics []string) (map[TopicPartition]int64, error)
	LogStartOffsets(ctx context.Context, topics []string) (map[TopicPartition]int64, error)
	ConsumerGroups(ctx context.Context) ([]models.ConsumerGroup, error)
	ConsumerGroupOffsets(ctx context.Context, group string) (map[TopicPartition]int64, error)
	Close()
}

// TopicPartition is the map key used throughout the Scraper API. Exported so
// the collector — and unit-test fakes — can construct it directly.
type TopicPartition struct {
	Topic     string
	Partition int32
}

func TP(topic string, p int32) TopicPartition { return TopicPartition{Topic: topic, Partition: p} }

type AdminClient struct {
	cluster string
	cl      *kgo.Client
	adm     *kadm.Client
}

func NewAdminClient(ctx context.Context, cluster string, brokers []string) (*AdminClient, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("kaflens-collector"),
		kgo.DialTimeout(5*time.Second),
		// We never produce or consume — only metadata RPCs — so default
		// session/request configs are fine.
	)
	if err != nil {
		return nil, fmt.Errorf("new kafka client: %w", err)
	}
	adm := kadm.NewClient(cl)

	// Quick probe so we surface bad config early.
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := adm.BrokerMetadata(pctx); err != nil {
		cl.Close()
		return nil, fmt.Errorf("kafka probe: %w", err)
	}
	return &AdminClient{cluster: cluster, cl: cl, adm: adm}, nil
}

func (a *AdminClient) Close() {
	if a == nil {
		return
	}
	a.cl.Close()
}

func (a *AdminClient) ClusterID(ctx context.Context) (string, int32, error) {
	md, err := a.adm.BrokerMetadata(ctx)
	if err != nil {
		return "", 0, err
	}
	return md.Cluster, md.Controller, nil
}

func (a *AdminClient) Brokers(ctx context.Context) ([]models.Broker, error) {
	md, err := a.adm.BrokerMetadata(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]models.Broker, 0, len(md.Brokers))
	for _, b := range md.Brokers {
		rack := ""
		if b.Rack != nil {
			rack = *b.Rack
		}
		out = append(out, models.Broker{
			Cluster:      a.cluster,
			ID:           b.NodeID,
			Host:         b.Host,
			Port:         b.Port,
			Rack:         rack,
			IsController: b.NodeID == md.Controller,
		})
	}
	return out, nil
}

func (a *AdminClient) Topics(ctx context.Context) ([]models.Topic, []models.Partition, error) {
	md, err := a.adm.Metadata(ctx)
	if err != nil {
		return nil, nil, err
	}
	var topics []models.Topic
	var parts []models.Partition
	for name, t := range md.Topics {
		// franz-go represents partition errors via t.Err; we still emit what
		// we have so the dashboard can show partial info during incidents.
		var rep int32
		for _, p := range t.Partitions {
			if int32(len(p.Replicas)) > rep {
				rep = int32(len(p.Replicas))
			}
		}
		topics = append(topics, models.Topic{
			Cluster:     a.cluster,
			Name:        name,
			Partitions:  int32(len(t.Partitions)),
			Replication: rep,
			Internal:    t.IsInternal,
		})
		for _, p := range t.Partitions {
			underReplicated := len(p.ISR) < len(p.Replicas)
			parts = append(parts, models.Partition{
				Cluster:         a.cluster,
				Topic:           name,
				Partition:       p.Partition,
				Leader:          p.Leader,
				Replicas:        p.Replicas,
				ISR:             p.ISR,
				UnderReplicated: underReplicated,
			})
		}
	}
	return topics, parts, nil
}

func (a *AdminClient) LogEndOffsets(ctx context.Context, topics []string) (map[TopicPartition]int64, error) {
	if len(topics) == 0 {
		return map[TopicPartition]int64{}, nil
	}
	off, err := a.adm.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	out := make(map[TopicPartition]int64, 64)
	off.Each(func(o kadm.ListedOffset) {
		out[TP(o.Topic, o.Partition)] = o.Offset
	})
	return out, nil
}

func (a *AdminClient) LogStartOffsets(ctx context.Context, topics []string) (map[TopicPartition]int64, error) {
	if len(topics) == 0 {
		return map[TopicPartition]int64{}, nil
	}
	off, err := a.adm.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, err
	}
	out := make(map[TopicPartition]int64, 64)
	off.Each(func(o kadm.ListedOffset) {
		out[TP(o.Topic, o.Partition)] = o.Offset
	})
	return out, nil
}

func (a *AdminClient) ConsumerGroups(ctx context.Context) ([]models.ConsumerGroup, error) {
	listed, err := a.adm.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	groupIDs := listed.Groups()
	if len(groupIDs) == 0 {
		return nil, nil
	}
	desc, err := a.adm.DescribeGroups(ctx, groupIDs...)
	if err != nil {
		return nil, err
	}
	out := make([]models.ConsumerGroup, 0, len(desc))
	for _, d := range desc {
		out = append(out, models.ConsumerGroup{
			Cluster:  a.cluster,
			GroupID:  d.Group,
			State:    d.State,
			Protocol: d.Protocol,
			Members:  int32(len(d.Members)),
		})
	}
	return out, nil
}

func (a *AdminClient) ConsumerGroupOffsets(ctx context.Context, group string) (map[TopicPartition]int64, error) {
	// FetchOffsets returns *all* committed offsets for the group; we want
	// the full set, not a per-topic subset, so this is the correct call.
	resps, err := a.adm.FetchOffsets(ctx, group)
	if err != nil {
		return nil, err
	}
	out := make(map[TopicPartition]int64, 32)
	resps.Each(func(r kadm.OffsetResponse) {
		out[TP(r.Topic, r.Partition)] = r.At
	})
	return out, nil
}
