package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/LuCh-Ans/template/internal/config"
)

type Consumer struct {
	client       consumerClient
	source       lagSource
	handler      commandHandler
	cfg          config.ConsumerConfig
	logger       *slog.Logger
	registration metric.Registration
	mu           sync.Mutex
	cancelPoll   context.CancelFunc
	cancelWork   context.CancelFunc
	done         chan struct{}
	stopped      bool
	partsMu      sync.Mutex
	owned        map[int32]*partitionJob
	slots        chan struct{}
	workers      sync.WaitGroup
	lagMu        sync.Mutex
	bounds       LagSnapshot
	committed    map[int32]int64
}

func NewConsumer(kafkaCfg config.KafkaConfig, cfg config.ConsumerConfig, handler commandHandler, logger *slog.Logger) (*Consumer, error) {
	if err := errors.Join(kafkaCfg.Validate(), cfg.Validate()); err != nil {
		return nil, fmt.Errorf("invalid consumer config: %w", err)
	}
	if handler == nil || logger == nil {
		return nil, fmt.Errorf("consumer handler and logger are required")
	}
	consumer := &Consumer{handler: handler, cfg: cfg, logger: logger, owned: map[int32]*partitionJob{}, slots: make(chan struct{}, cfg.Workers), committed: map[int32]int64{}}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaCfg.Brokers...), kgo.ConsumerGroup(cfg.Group), kgo.ConsumeTopics(cfg.CommandsTopic), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
		// Only the current message must finish when a partition is revoked.
		kgo.RebalanceTimeout(cfg.ProcessingTimeout+kafkaCfg.PublishTimeout+cfg.CommitTimeout+10*time.Second),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.Dialer(func(ctx context.Context, network, address string) (net.Conn, error) {
			dialer := net.Dialer{Timeout: cfg.CommitTimeout}
			return dialer.DialContext(ctx, network, brokerAddress(address, kafkaCfg.LoopbackHost))
		}),
		kgo.OnPartitionsAssigned(consumer.assignPartitions), kgo.OnPartitionsRevoked(consumer.revokePartitions), kgo.OnPartitionsLost(consumer.losePartitions),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	consumer.client = client
	consumer.source = &brokerLagSource{client: client}
	if err := consumer.registerLag(otel.Meter("trip-service/commands")); err != nil {
		client.Close()
		return nil, fmt.Errorf("initialize consumer lag metric: %w", err)
	}
	return consumer, nil
}

func (c *Consumer) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done != nil || c.stopped {
		return fmt.Errorf("consumer already started or stopped")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pollCtx, cancelPoll := context.WithCancel(ctx)
	workCtx, cancelWork := context.WithCancel(ctx)
	c.cancelPoll, c.cancelWork, c.done = cancelPoll, cancelWork, make(chan struct{})
	go func() { defer close(c.done); c.run(pollCtx, workCtx) }()
	return nil
}

func (c *Consumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return nil
	}
	c.stopped = true
	done := c.done
	if done != nil {
		c.cancelPoll()
	}
	c.mu.Unlock()
	var err error
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			c.cancelWork()
			<-done
			err = ctx.Err()
		}
		c.cancelWork()
	}
	leaveCtx, cancel := context.WithTimeout(ctx, c.cfg.CommitTimeout)
	err = errors.Join(err, c.client.LeaveGroupContext(leaveCtx))
	cancel()
	c.client.Close()
	if c.registration != nil {
		err = errors.Join(err, c.registration.Unregister())
	}
	return err
}

func (c *Consumer) run(pollCtx, workCtx context.Context) {
	c.logger.InfoContext(workCtx, "command consumer started", "group", c.cfg.Group, "topic", c.cfg.CommandsTopic)
	defer c.logger.InfoContext(workCtx, "command consumer stopped")
	c.refreshLag(pollCtx)
	var monitor sync.WaitGroup
	monitor.Go(func() { c.monitorLag(pollCtx) })
	for pollCtx.Err() == nil {
		fetches := c.client.PollRecords(pollCtx, c.cfg.BatchSize)
		for _, failure := range fetches.Errors() {
			if pollCtx.Err() == nil && !errors.Is(failure.Err, kgo.ErrClientClosed) {
				c.logger.WarnContext(workCtx, "Kafka fetch failed", "error", failure.Err)
			}
		}
		fetches.EachPartition(func(partition kgo.FetchTopicPartition) { c.dispatch(pollCtx, workCtx, partition) })
		// Revoke callbacks wait only for affected partitions, not the entire poll batch.
		c.client.AllowRebalance()
	}
	c.workers.Wait()
	monitor.Wait()
}
