//go:build integration

package tripevents_test

import (
	"context"
	"testing"
	"time"

	"github.com/LuCh-Ans/template/internal/gateway/tripevents"
	"github.com/LuCh-Ans/template/internal/infra/kafka"
	kafkatest "github.com/LuCh-Ans/template/internal/testutil/kafka"
)

func TestPublishTripCompletedToKafka(t *testing.T) {
	cfg := kafkatest.Config(t)
	reader := kafkatest.Reader(t, cfg)
	producer, err := kafka.NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
		defer cancel()
		if err := producer.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	publisher, err := tripevents.New(producer, cfg.EventsTopic)
	if err != nil {
		t.Fatal(err)
	}
	event := testEvent()
	if err := publisher.PublishTripCompleted(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	record := kafkatest.Read(t, reader, event.TripID.String())[event.TripID.String()]
	message := kafka.Message{Topic: record.Topic, Key: record.Key, Value: record.Value}
	for _, header := range record.Headers {
		message.Headers = append(message.Headers, kafka.Header{Key: header.Key, Value: header.Value})
	}
	assertMessage(t, event, message)
}
