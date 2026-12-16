//go:build integration

package kafka

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	kafkatest "github.com/LuCh-Ans/template/internal/testutil/kafka"
)

func kafkaConsumerFixture(t *testing.T, handler commandHandler, batchSize int) (*Consumer, *kgo.Client, func(), string, string, []string) {
	t.Helper()
	cfg := kafkatest.Config(t)
	ccfg := kafkatest.ConsumerConfig(t)
	ccfg.BatchSize = batchSize
	consumer, err := NewConsumer(cfg, ccfg, handler, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	stop := func() {
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
			defer cancel()
			if err := consumer.Stop(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(stop)
	writer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(writer.Close)
	return consumer, writer, stop, ccfg.CommandsTopic, ccfg.Group, cfg.Brokers
}

func TestConsumerLagCountsAllKafkaPartitionsBeforeProcessing(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	handler := NewMockcommandHandler(gomock.NewController(t))
	handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ Record) error {
		once.Do(func() { close(entered) })
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}).AnyTimes()
	consumer, writer, _, topic, _, _ := kafkaConsumerFixture(t, handler, 1)
	t.Cleanup(func() { close(release) })
	records := []*kgo.Record{{Topic: topic, Partition: 0, Value: []byte("{}")}, {Topic: topic, Partition: 1, Value: []byte("{}")}, {Topic: topic, Partition: 2, Value: []byte("{}")}}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := writer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := consumer.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got := consumer.Lag(); got != 3 {
		t.Fatalf("3 pending records in 3 partitions: lag=%d", got)
	}
}

func TestConsumerFastKafkaPartitionProcessesNewPollWhileOtherBlocked(t *testing.T) {
	slowEntered, fastEntered, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	handler := NewMockcommandHandler(gomock.NewController(t))
	handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, record Record) error {
		switch string(record.Value) {
		case "slow":
			close(slowEntered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		case "fast1":
			close(fastEntered)
		}
		return nil
	}).Times(3)
	consumer, writer, stop, topic, group, brokers := kafkaConsumerFixture(t, handler, 1)
	var releaseOnce sync.Once
	releaseSlow := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseSlow)
	slow := &kgo.Record{Topic: topic, Partition: 0, Value: []byte("slow")}
	fast := &kgo.Record{Topic: topic, Partition: 1, Value: []byte("fast1")}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	if err := writer.ProduceSync(ctx, slow, fast).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := consumer.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, entered := range []<-chan struct{}{slowEntered, fastEntered} {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	kafkatest.WaitCommitted(t, brokers, group, topic, 1, fast.Offset+1)
	// The next record was not present in the poll that contained the blocked partition.
	next := &kgo.Record{Topic: topic, Partition: 1, Value: []byte("fast2")}
	if err := writer.ProduceSync(ctx, next).FirstErr(); err != nil {
		t.Fatal(err)
	}
	kafkatest.WaitCommitted(t, brokers, group, topic, 1, next.Offset+1)
	select {
	case <-release:
		t.Fatal("slow partition was released before fast progress")
	default:
	}
	releaseSlow()
	kafkatest.WaitCommitted(t, brokers, group, topic, 0, slow.Offset+1)
	stop()
	if consumer.Lag() != 0 {
		t.Fatal("lag did not drain", consumer.Lag())
	}
}
