package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/LuCh-Ans/template/internal/config"
)

func TestConsumerConfig(t *testing.T) {
	setRequiredEnv(t)
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	want := config.ConsumerConfig{CommandsTopic: "trip.commands.v1", DLQTopic: "trip.commands.v1.dlq", Group: "trip-service", Workers: 4, BatchSize: 128, ProcessingTimeout: 5 * time.Second, CommitTimeout: 2 * time.Second, LagInterval: time.Second}
	if cfg.Consumer != want {
		t.Fatalf("config=%+v", cfg.Consumer)
	}
	for _, tc := range []struct{ key, value string }{
		{"TRIP_COMMANDS_TOPIC", "invalid/topic"},
		{"TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1"},
		{"CONSUMER_GROUP", " "},
		{"CONSUMER_WORKERS", "0"},
		{"CONSUMER_BATCH_SIZE", "-1"},
		{"CONSUMER_PROCESSING_TIMEOUT", "0s"},
		{"CONSUMER_COMMIT_TIMEOUT", "invalid"},
		{"CONSUMER_LAG_INTERVAL", "0s"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			_, err := config.Load()
			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("error=%v,want %s", err, tc.key)
			}
		})
	}
}
