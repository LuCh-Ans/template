package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type partitionJob struct {
	stop   chan struct{}
	done   chan struct{}
	cancel context.CancelFunc
}

func (c *Consumer) assignPartitions(_ context.Context, client *kgo.Client, partitions map[string][]int32) {
	c.partsMu.Lock()
	defer c.partsMu.Unlock()
	resume := map[string][]int32{}
	for _, id := range partitions[c.cfg.CommandsTopic] {
		current, exists := c.owned[id]
		if !exists {
			c.owned[id] = nil
		}
		// Cooperative assignment may mention retained partitions; busy ones stay paused.
		if current == nil {
			resume[c.cfg.CommandsTopic] = append(resume[c.cfg.CommandsTopic], id)
		}
	}
	if len(resume) == 0 {
		return
	}
	// Pauses outlive group assignments in franz-go.
	if client != nil {
		client.ResumeFetchPartitions(resume)
	} else {
		c.client.ResumeFetchPartitions(resume)
	}
}

func (c *Consumer) revokePartitions(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	c.releasePartitions(partitions, false)
}

func (c *Consumer) losePartitions(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
	c.releasePartitions(partitions, true)
}

func (c *Consumer) releasePartitions(partitions map[string][]int32, lost bool) {
	c.partsMu.Lock()
	var jobs []*partitionJob
	for _, id := range partitions[c.cfg.CommandsTopic] {
		job := c.owned[id]
		delete(c.owned, id)
		if job != nil {
			close(job.stop)
			if lost {
				job.cancel()
			}
			jobs = append(jobs, job)
		}
	}
	c.partsMu.Unlock()
	// Commits finish before the revoke callback returns and ownership changes.
	for _, job := range jobs {
		<-job.done
	}
}

func (c *Consumer) dispatch(pollCtx, workCtx context.Context, partition kgo.FetchTopicPartition) {
	if len(partition.Records) == 0 || pollCtx.Err() != nil {
		return
	}
	c.partsMu.Lock()
	defer c.partsMu.Unlock()
	current, assigned := c.owned[partition.Partition]
	if !assigned || current != nil {
		return
	}
	ctx, cancel := context.WithCancel(workCtx)
	job := &partitionJob{stop: make(chan struct{}), done: make(chan struct{}), cancel: cancel}
	c.owned[partition.Partition] = job
	c.client.PauseFetchPartitions(map[string][]int32{partition.Topic: {partition.Partition}})
	c.observeEnd(partition.Partition, partition.HighWatermark)
	c.workers.Go(func() {
		failed := c.processPartition(pollCtx, ctx, job, partition)
		c.finishPartition(pollCtx, ctx, job, partition, failed)
	})
}

func (c *Consumer) finishPartition(pollCtx, ctx context.Context, job *partitionJob, partition kgo.FetchTopicPartition, failed *kgo.Record) {
	defer close(job.done)
	defer job.cancel()
	c.partsMu.Lock()
	defer c.partsMu.Unlock()
	if c.owned[partition.Partition] != job {
		return
	}
	// The ownership mutex also serializes rewind/resume with revoke/loss callbacks.
	if failed != nil && pollCtx.Err() == nil && ctx.Err() == nil {
		c.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{failed.Topic: {failed.Partition: {Epoch: failed.LeaderEpoch, Offset: failed.Offset}}})
	}
	c.owned[partition.Partition] = nil
	if pollCtx.Err() == nil {
		c.client.ResumeFetchPartitions(map[string][]int32{partition.Topic: {partition.Partition}})
	}
}

func (c *Consumer) processPartition(pollCtx, ctx context.Context, job *partitionJob, partition kgo.FetchTopicPartition) *kgo.Record {
	for _, record := range partition.Records {
		select {
		case <-pollCtx.Done():
			return nil
		case <-ctx.Done():
			return nil
		case <-job.stop:
			return nil
		case c.slots <- struct{}{}:
		}
		if pollCtx.Err() != nil || ctx.Err() != nil || stopped(job.stop) {
			<-c.slots
			return nil
		}
		err := c.processRecord(ctx, record)
		<-c.slots
		if err != nil {
			return record
		}
	}
	return nil
}

func stopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

func (c *Consumer) processRecord(ctx context.Context, record *kgo.Record) error {
	message := Record{Message: Message{Topic: record.Topic, Key: record.Key, Value: record.Value}, Partition: record.Partition, Offset: record.Offset}
	for _, header := range record.Headers {
		message.Headers = append(message.Headers, Header{Key: header.Key, Value: header.Value})
	}
	if err := c.handler.Handle(ctx, message); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	commitCtx, cancel := context.WithTimeout(ctx, c.cfg.CommitTimeout)
	defer cancel()
	if err := c.client.CommitRecords(commitCtx, record); err != nil {
		c.logger.ErrorContext(ctx, "command offset commit failed", "error", err, "partition", record.Partition, "offset", record.Offset)
		return err
	}
	c.recordCommit(record.Partition, record.Offset+1)
	return nil
}
