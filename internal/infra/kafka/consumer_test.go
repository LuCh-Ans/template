package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/LuCh-Ans/template/internal/config"
)

const commandTopic = "trip.commands.v1"

func mockConsumer(t *testing.T) (*Consumer, *MockconsumerClient, *MockcommandHandler) {
	t.Helper()
	ctrl := gomock.NewController(t)
	client := NewMockconsumerClient(ctrl)
	handler := NewMockcommandHandler(ctrl)
	source := NewMocklagSource(ctrl)
	source.EXPECT().Snapshot(gomock.Any(), gomock.Any(), gomock.Any()).Return(LagSnapshot{Starts: map[int32]int64{}, Ends: map[int32]int64{}, Committed: map[int32]int64{}}, nil).AnyTimes()
	consumer := &Consumer{client: client, source: source, handler: handler, cfg: config.ConsumerConfig{CommandsTopic: commandTopic, Workers: 2, BatchSize: 32, CommitTimeout: time.Second, LagInterval: time.Hour}, logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), owned: map[int32]*partitionJob{0: nil, 1: nil, 2: nil}, slots: make(chan struct{}, 2), committed: map[int32]int64{}}
	client.EXPECT().PauseFetchPartitions(gomock.Any()).Return(nil).AnyTimes()
	client.EXPECT().ResumeFetchPartitions(gomock.Any()).AnyTimes()
	return consumer, client, handler
}

func testFetches(partitions ...[]*kgo.Record) kgo.Fetches {
	topic := kgo.FetchTopic{Topic: commandTopic}
	for _, records := range partitions {
		topic.Partitions = append(topic.Partitions, kgo.FetchPartition{Partition: records[0].Partition, HighWatermark: records[len(records)-1].Offset + 1, Records: records})
	}
	return kgo.Fetches{{Topics: []kgo.FetchTopic{topic}}}
}

func dispatchFetches(consumer *Consumer, ctx context.Context, fetches kgo.Fetches) {
	fetches.EachPartition(func(partition kgo.FetchTopicPartition) { consumer.dispatch(ctx, ctx, partition) })
}

func TestConsumerPartitionOrderingAndConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		consumer, client, handler := mockConsumer(t)
		first := &kgo.Record{Topic: commandTopic, Partition: 0, Offset: 10, Value: []byte("first")}
		next := &kgo.Record{Topic: commandTopic, Partition: 0, Offset: 11, Value: []byte("next")}
		other := &kgo.Record{Topic: commandTopic, Partition: 1, Offset: 20, Value: []byte("other")}
		release := make(chan struct{})
		var committed atomic.Bool
		handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, record Record) error {
			switch string(record.Value) {
			case "first":
				<-release
			case "other":
				close(release)
			case "next":
				if !committed.Load() {
					t.Error("partition advanced before commit")
				}
			}
			return nil
		}).Times(3)
		client.EXPECT().CommitRecords(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, records ...*kgo.Record) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("missing commit timeout")
			}
			if records[0] == first {
				committed.Store(true)
			}
			return nil
		}).Times(3)
		dispatchFetches(consumer, t.Context(), testFetches([]*kgo.Record{first, next}, []*kgo.Record{other}))
		consumer.workers.Wait()
		if consumer.Lag() != 0 {
			t.Fatal("lag", consumer.Lag())
		}
	})
}

func TestConsumerDoesNotCommitPastFailure(t *testing.T) {
	failure := errors.New("transport failed")
	for _, commitFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "DLQ publish failed", true: "offset commit failed"}[commitFails], func(t *testing.T) {
			consumer, client, handler := mockConsumer(t)
			first := &kgo.Record{Topic: commandTopic, Partition: 0, Offset: 10, LeaderEpoch: 3}
			next := &kgo.Record{Topic: commandTopic, Partition: 0, Offset: 11}
			var handlerErr error
			if !commitFails {
				handlerErr = failure
			}
			handler.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(handlerErr)
			if commitFails {
				client.EXPECT().CommitRecords(gomock.Any(), first).Return(failure)
			}
			client.EXPECT().SetOffsets(map[string]map[int32]kgo.EpochOffset{commandTopic: {0: {Epoch: 3, Offset: 10}}})
			dispatchFetches(consumer, t.Context(), testFetches([]*kgo.Record{first, next}))
			consumer.workers.Wait()
			if consumer.committed[0] != 0 {
				t.Fatal("failure committed an offset")
			}
		})
	}
}

func TestConsumerFastPartitionContinuesAcrossPolls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		consumer, client, handler := mockConsumer(t)
		slow := &kgo.Record{Topic: commandTopic, Partition: 0, Value: []byte("slow")}
		first := &kgo.Record{Topic: commandTopic, Partition: 1, Value: []byte("fast1")}
		second := &kgo.Record{Topic: commandTopic, Partition: 1, Offset: 1, Value: []byte("fast2")}
		slowEntered, release, fastDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
		client.EXPECT().PollRecords(gomock.Any(), 32).Return(testFetches([]*kgo.Record{slow}, []*kgo.Record{first}))
		client.EXPECT().PollRecords(gomock.Any(), 32).DoAndReturn(func(ctx context.Context, _ int) kgo.Fetches {
			for consumerBusy(consumer, 1) {
				synctest.Wait()
			}
			return testFetches([]*kgo.Record{second})
		})
		client.EXPECT().PollRecords(gomock.Any(), 32).DoAndReturn(func(ctx context.Context, _ int) kgo.Fetches { <-ctx.Done(); return nil })
		handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, record Record) error {
			switch string(record.Value) {
			case "slow":
				close(slowEntered)
				<-release
			case "fast2":
				close(fastDone)
			}
			return nil
		}).Times(3)
		client.EXPECT().CommitRecords(gomock.Any(), gomock.Any()).Return(nil).Times(3)
		client.EXPECT().AllowRebalance().AnyTimes()
		client.EXPECT().LeaveGroupContext(gomock.Any()).Return(nil)
		client.EXPECT().Close()
		if err := consumer.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-slowEntered
		<-fastDone
		close(release)
		if err := consumer.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func consumerBusy(consumer *Consumer, id int32) bool {
	consumer.partsMu.Lock()
	defer consumer.partsMu.Unlock()
	return consumer.owned[id] != nil
}

func TestConsumerShutdownDrainsCurrentRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		consumer, client, handler := mockConsumer(t)
		record := &kgo.Record{Topic: commandTopic, Offset: 1}
		entered, release := make(chan struct{}), make(chan struct{})
		client.EXPECT().PollRecords(gomock.Any(), 32).Return(testFetches([]*kgo.Record{record}))
		client.EXPECT().PollRecords(gomock.Any(), 32).DoAndReturn(func(ctx context.Context, _ int) kgo.Fetches { <-ctx.Done(); return nil }).AnyTimes()
		handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ Record) error {
			close(entered)
			<-release
			if ctx.Err() != nil {
				t.Error("current message was cancelled")
			}
			return nil
		})
		client.EXPECT().CommitRecords(gomock.Any(), record).Return(nil)
		client.EXPECT().AllowRebalance().AnyTimes()
		client.EXPECT().LeaveGroupContext(gomock.Any()).Return(nil)
		client.EXPECT().Close()
		if err := consumer.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-entered
		done := make(chan error, 1)
		go func() { done <- consumer.Stop(t.Context()) }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatal("stopped early", err)
		default:
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if err := consumer.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := consumer.Start(t.Context()); err == nil {
			t.Fatal("restarted after close")
		}
	})
}

func TestConsumerShutdownDeadlineCancelsProcessing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		consumer, client, handler := mockConsumer(t)
		record := &kgo.Record{Topic: commandTopic, Offset: 1}
		entered := make(chan struct{})
		client.EXPECT().PollRecords(gomock.Any(), 32).Return(testFetches([]*kgo.Record{record}))
		client.EXPECT().PollRecords(gomock.Any(), 32).DoAndReturn(func(ctx context.Context, _ int) kgo.Fetches { <-ctx.Done(); return nil }).AnyTimes()
		handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ Record) error { close(entered); <-ctx.Done(); return ctx.Err() })
		client.EXPECT().AllowRebalance().AnyTimes()
		client.EXPECT().LeaveGroupContext(gomock.Any()).Return(nil)
		client.EXPECT().Close()
		if err := consumer.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-entered
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := consumer.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	})
}

func TestConsumerRevocationDrainsOnlyCurrentMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		consumer, client, handler := mockConsumer(t)
		first := &kgo.Record{Topic: commandTopic, Offset: 0}
		next := &kgo.Record{Topic: commandTopic, Offset: 1}
		entered, release := make(chan struct{}), make(chan struct{})
		handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ Record) error {
			close(entered)
			<-release
			if ctx.Err() != nil {
				t.Error("revocation cancelled current message")
			}
			return nil
		})
		client.EXPECT().CommitRecords(gomock.Any(), first).Return(nil)
		dispatchFetches(consumer, t.Context(), testFetches([]*kgo.Record{first, next}))
		<-entered
		done := make(chan struct{})
		go func() {
			consumer.revokePartitions(t.Context(), nil, map[string][]int32{commandTopic: {0}})
			close(done)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("revoked before commit")
		default:
		}
		close(release)
		<-done
		consumer.workers.Wait()
		if _, owned := consumer.owned[0]; owned {
			t.Fatal("revoked partition retained")
		}
	})
}

func TestConsumerLossCancelsWithoutCommitting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		consumer, _, handler := mockConsumer(t)
		entered := make(chan struct{})
		handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ Record) error { close(entered); <-ctx.Done(); return nil })
		dispatchFetches(consumer, t.Context(), testFetches([]*kgo.Record{{Topic: commandTopic}}))
		<-entered
		consumer.losePartitions(t.Context(), nil, map[string][]int32{commandTopic: {0}})
		consumer.workers.Wait()
	})
}

func TestConsumerLagMetricIncludesUnreadPartitions(t *testing.T) {
	consumer, _, _ := mockConsumer(t)
	consumer.bounds = LagSnapshot{Starts: map[int32]int64{0: 5}, Ends: map[int32]int64{0: 8, 1: 4, 2: 7}, Committed: map[int32]int64{1: 1, 2: 2}}
	consumer.recordCommit(0, 6)
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	if err := consumer.registerLag(provider.Meter("test")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := consumer.registration.Unregister(); err != nil {
			t.Error(err)
		}
	})
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "tripgo.consumer.lag" {
				continue
			}
			points := instrument.Data.(metricdata.Gauge[int64]).DataPoints
			if len(points) != 1 || points[0].Value != 10 || points[0].Attributes.Len() != 0 {
				t.Fatal(points)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("missing lag gauge")
	}
}

func TestConsumerWorkerLimitAndShutdownSkipQueuedPartitions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		consumer, client, handler := mockConsumer(t)
		pollCtx, cancelPoll := context.WithCancel(t.Context())
		defer cancelPoll()
		entered, release := make(chan struct{}, 8), make(chan struct{})
		handler.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, Record) error { entered <- struct{}{}; <-release; return nil }).Times(2)
		client.EXPECT().CommitRecords(gomock.Any(), gomock.Any()).Return(nil).Times(2)
		partitions := make([][]*kgo.Record, 0, 8)
		for id := range int32(8) {
			consumer.owned[id] = nil
			partitions = append(partitions, []*kgo.Record{{Topic: commandTopic, Partition: id}})
		}
		testFetches(partitions...).EachPartition(func(partition kgo.FetchTopicPartition) { consumer.dispatch(pollCtx, t.Context(), partition) })
		<-entered
		<-entered
		synctest.Wait()
		if len(entered) != 0 {
			t.Fatal("worker limit exceeded")
		}
		cancelPoll()
		close(release)
		consumer.workers.Wait()
	})
}

func TestCooperativeAssignmentDoesNotResumeBusyPartition(t *testing.T) {
	consumer, _, _ := mockConsumer(t)
	client := NewMockconsumerClient(gomock.NewController(t))
	consumer.client = client
	busy := &partitionJob{}
	consumer.owned[0] = busy
	client.EXPECT().ResumeFetchPartitions(map[string][]int32{commandTopic: {1}})
	consumer.assignPartitions(t.Context(), nil, map[string][]int32{commandTopic: {0, 1}})
	if consumer.owned[0] != busy {
		t.Fatal("retained worker replaced during assignment")
	}
}
