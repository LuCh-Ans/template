package kafka

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/LuCh-Ans/template/internal/config"
)

const (
	dockerHost  = "host.docker.internal"
	localBroker = "localhost:9092"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestProducerPublish(t *testing.T) {
	failure := errors.New("broker unavailable")
	for _, tc := range []struct {
		name  string
		cause error
	}{{"ok", nil}, {"error", failure}} {
		t.Run(tc.name, func(t *testing.T) {
			cause := tc.cause
			client := NewMockproducerClient(gomock.NewController(t))
			producer := &Producer{client: client, timeout: time.Second}
			message := Message{Topic: "events", Key: []byte("trip"), Value: []byte("payload"), Headers: []Header{{Key: "event_id", Value: []byte("event")}}}
			client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > time.Second {
					t.Error("missing publish deadline")
				}
				if len(records) != 1 {
					t.Fatalf("records=%v", records)
				}
				record := records[0]
				if record.Topic != message.Topic || string(record.Key) != "trip" || string(record.Value) != "payload" || len(record.Headers) != 1 || record.Headers[0].Key != "event_id" || string(record.Headers[0].Value) != "event" {
					t.Errorf("record=%+v", record)
				}
				return kgo.ProduceResults{{Record: record, Err: cause}}
			})
			if err := producer.Publish(t.Context(), message); !errors.Is(err, cause) {
				t.Fatalf("error=%v, want %v", err, cause)
			}
		})
	}
}

func TestProducerTimeoutAndCancellation(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(map[bool]string{false: "timeout", true: "caller cancellation"}[cancelled], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := NewMockproducerClient(gomock.NewController(t))
				producer := &Producer{client: client, timeout: time.Second}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if cancelled {
					cancel()
				}
				client.EXPECT().ProduceSync(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, records ...*kgo.Record) kgo.ProduceResults {
					<-ctx.Done()
					return kgo.ProduceResults{{Record: records[0], Err: ctx.Err()}}
				})
				want := context.DeadlineExceeded
				if cancelled {
					want = context.Canceled
				}
				if err := producer.Publish(ctx, Message{}); !errors.Is(err, want) {
					t.Fatalf("error=%v", err)
				}
			})
		})
	}
}

func TestProducerCloseOnceEvenIfFlushFails(t *testing.T) {
	failure := errors.New("flush failed")
	client := NewMockproducerClient(gomock.NewController(t))
	producer := &Producer{client: client}
	gomock.InOrder(client.EXPECT().Flush(gomock.Any()).Return(failure), client.EXPECT().Close())
	for range 2 {
		if err := producer.Close(t.Context()); !errors.Is(err, failure) {
			t.Fatalf("error=%v", err)
		}
	}
}

func TestProducerConfiguration(t *testing.T) {
	if _, err := NewProducer(config.KafkaConfig{}); err == nil {
		t.Fatal("accepted invalid configuration")
	}
	producer, err := NewProducer(config.KafkaConfig{Brokers: []string{"localhost:24092"}, EventsTopic: config.DefaultTripEventsTopic, PublishTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := producer.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestBrokerAddressMapping(t *testing.T) {
	for _, tc := range []struct{ address, override, want string }{
		{"localhost:24092", dockerHost, "host.docker.internal:24092"},
		{"LOCALHOST.:24092", dockerHost, "host.docker.internal:24092"},
		{"127.0.0.2:9092", dockerHost, "host.docker.internal:9092"},
		{"[::1]:9093", dockerHost, "host.docker.internal:9093"},
		{localBroker, "::1", "[::1]:9092"},
		{"kafka.internal:9092", dockerHost, "kafka.internal:9092"},
		{"192.168.1.1:9092", dockerHost, "192.168.1.1:9092"},
		{localBroker, "", localBroker},
		{"invalid", dockerHost, "invalid"},
	} {
		if got := brokerAddress(tc.address, tc.override); got != tc.want {
			t.Errorf("address=%s override=%s: %s, want %s", tc.address, tc.override, got, tc.want)
		}
	}
}
