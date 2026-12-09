//go:build integration

package kafka

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/LuCh-Ans/template/internal/config"
)

func TestProducerUnavailableBrokerIsBounded(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	producer, err := NewProducer(config.KafkaConfig{Brokers: []string{address}, EventsTopic: config.DefaultTripEventsTopic, PublishTimeout: 100 * time.Millisecond})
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
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	started := time.Now()
	if err := producer.Publish(ctx, Message{Topic: config.DefaultTripEventsTopic, Key: []byte("trip"), Value: []byte("{}")}); err == nil {
		t.Fatal("unavailable broker accepted record")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("publish exceeded configured bound: %v", elapsed)
	}
}
