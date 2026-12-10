package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.opentelemetry.io/otel/metric"
)

type LagSnapshot struct {
	Starts    map[int32]int64
	Ends      map[int32]int64
	Committed map[int32]int64
}

type brokerLagSource struct{ client requestClient }

func (s *brokerLagSource) Snapshot(ctx context.Context, group, topic string) (LagSnapshot, error) {
	metadata := kmsg.NewPtrMetadataRequest()
	metadata.AllowAutoTopicCreation = false
	metadata.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	response, err := s.client.Request(ctx, metadata)
	if err != nil {
		return LagSnapshot{}, fmt.Errorf("get lag metadata: %w", err)
	}
	var partitions []int32
	for _, entry := range response.(*kmsg.MetadataResponse).Topics {
		if entry.ErrorCode != 0 {
			return LagSnapshot{}, kerr.ErrorForCode(entry.ErrorCode)
		}
		for _, partition := range entry.Partitions {
			if partition.ErrorCode != 0 {
				return LagSnapshot{}, kerr.ErrorForCode(partition.ErrorCode)
			}
			partitions = append(partitions, partition.Partition)
		}
	}
	starts, err := s.offsets(ctx, topic, partitions, -2)
	if err != nil {
		return LagSnapshot{}, err
	}
	ends, err := s.offsets(ctx, topic, partitions, -1)
	if err != nil {
		return LagSnapshot{}, err
	}
	request := kmsg.NewPtrOffsetFetchRequest()
	request.Group = group
	request.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: partitions}}
	response, err = s.client.Request(ctx, request)
	if errors.Is(err, kerr.GroupIDNotFound) {
		return LagSnapshot{Starts: starts, Ends: ends, Committed: map[int32]int64{}}, nil
	}
	if err != nil {
		return LagSnapshot{}, fmt.Errorf("get committed offsets for lag: %w", err)
	}
	fetched := response.(*kmsg.OffsetFetchResponse)
	committed := map[int32]int64{}
	if fetched.ErrorCode != 0 && fetched.ErrorCode != kerr.GroupIDNotFound.Code {
		return LagSnapshot{}, kerr.ErrorForCode(fetched.ErrorCode)
	}
	for _, entry := range fetched.Topics {
		for _, partition := range entry.Partitions {
			if partition.ErrorCode != 0 {
				return LagSnapshot{}, kerr.ErrorForCode(partition.ErrorCode)
			}
			if partition.Offset >= 0 {
				committed[partition.Partition] = partition.Offset
			}
		}
	}
	// Request normalizes legacy OffsetFetch requests for Kafka's batch API.
	return LagSnapshot{Starts: starts, Ends: ends, Committed: committed}, nil
}

func (s *brokerLagSource) offsets(ctx context.Context, topic string, partitions []int32, timestamp int64) (map[int32]int64, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	entry := kmsg.ListOffsetsRequestTopic{Topic: topic}
	for _, id := range partitions {
		partition := kmsg.NewListOffsetsRequestTopicPartition()
		partition.Partition = id
		partition.Timestamp = timestamp
		entry.Partitions = append(entry.Partitions, partition)
	}
	request.Topics = []kmsg.ListOffsetsRequestTopic{entry}
	response, err := s.client.Request(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("get log bounds for lag: %w", err)
	}
	offsets := map[int32]int64{}
	for _, entry := range response.(*kmsg.ListOffsetsResponse).Topics {
		for _, partition := range entry.Partitions {
			if partition.ErrorCode != 0 {
				return nil, kerr.ErrorForCode(partition.ErrorCode)
			}
			offsets[partition.Partition] = partition.Offset
		}
	}
	return offsets, nil
}

func (c *Consumer) refreshLag(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.CommitTimeout)
	defer cancel()
	snapshot, err := c.source.Snapshot(ctx, c.cfg.Group, c.cfg.CommandsTopic)
	if err != nil {
		if ctx.Err() == nil {
			c.logger.WarnContext(ctx, "consumer lag refresh failed", "error", err)
		}
		return
	}
	c.lagMu.Lock()
	defer c.lagMu.Unlock()
	for id, end := range c.bounds.Ends {
		snapshot.Ends[id] = max(snapshot.Ends[id], end)
	}
	c.bounds = snapshot
}

func (c *Consumer) monitorLag(ctx context.Context) {
	ticker := time.NewTicker(c.cfg.LagInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.refreshLag(ctx)
		}
	}
}

func (c *Consumer) observeEnd(partition int32, end int64) {
	c.lagMu.Lock()
	defer c.lagMu.Unlock()
	if c.bounds.Ends == nil {
		c.bounds.Ends = map[int32]int64{}
	}
	c.bounds.Ends[partition] = max(c.bounds.Ends[partition], end)
}

func (c *Consumer) recordCommit(partition int32, offset int64) {
	c.lagMu.Lock()
	defer c.lagMu.Unlock()
	c.committed[partition] = max(c.committed[partition], offset)
}

func (c *Consumer) Lag() int64 {
	c.lagMu.Lock()
	defer c.lagMu.Unlock()
	var lag int64
	for partition, end := range c.bounds.Ends {
		start := max(c.bounds.Starts[partition], c.bounds.Committed[partition], c.committed[partition])
		lag += max(0, end-start)
	}
	return lag
}

func (c *Consumer) registerLag(meter metric.Meter) error {
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithUnit("{message}"))
	if err != nil {
		return err
	}
	c.registration, err = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		observer.ObserveInt64(gauge, c.Lag())
		return nil
	}, gauge)
	return err
}
