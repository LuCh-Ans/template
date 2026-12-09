package config_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/LuCh-Ans/template/internal/config"
)

const (
	testKafkaBrokers = "localhost:24092"
	testBrokersKey   = "BROKER_BROKERS"
	testTopicKey     = "TRIP_EVENTS_TOPIC"
)

func TestKafkaConfig(t *testing.T) {
	for _, tc := range []struct{ name, brokers, topic, timeout, badKey string }{
		{"defaults", testKafkaBrokers, "", "", ""},
		{"multiple", " kafka-a:9092, [::1]:9093 ", "trip.events.v2", "750ms", ""},
		{"missing brokers", "", "", "", testBrokersKey},
		{"empty broker", "localhost:24092,", "", "", testBrokersKey},
		{"bad broker", "http://localhost:24092", "", "", testBrokersKey},
		{"bad topic", testKafkaBrokers, "bad topic", "", testTopicKey},
		{"dot topic", testKafkaBrokers, ".", "", testTopicKey},
		{"double dot topic", testKafkaBrokers, "..", "", testTopicKey},
		{"long topic", testKafkaBrokers, strings.Repeat("x", 250), "", testTopicKey},
		{"zero timeout", testKafkaBrokers, "", "0s", "KAFKA_PUBLISH_TIMEOUT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(testBrokersKey, tc.brokers)
			t.Setenv(testTopicKey, tc.topic)
			t.Setenv("KAFKA_PUBLISH_TIMEOUT", tc.timeout)
			cfg, err := config.Load()
			if tc.badKey != "" {
				if err == nil || !strings.Contains(err.Error(), tc.badKey) {
					t.Fatalf("error=%v,want %s", err, tc.badKey)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			wantBrokers := []string{testKafkaBrokers}
			wantTopic, wantTimeout := config.DefaultTripEventsTopic, 2*time.Second
			if tc.name == "multiple" {
				wantBrokers = []string{"kafka-a:9092", "[::1]:9093"}
				wantTopic = tc.topic
				wantTimeout = 750 * time.Millisecond
			}
			if !reflect.DeepEqual(cfg.Kafka.Brokers, wantBrokers) || cfg.Kafka.EventsTopic != wantTopic || cfg.Kafka.PublishTimeout != wantTimeout {
				t.Fatalf("Kafka=%+v", cfg.Kafka)
			}
		})
	}
}

func TestKafkaLoopbackHost(t *testing.T) {
	for _, host := range []string{"", "host.docker.internal", "::1", "127.0.0.1", "http://host", "host:9092", "bad host"} {
		t.Run(host, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("KAFKA_LOOPBACK_HOST", host)
			cfg, err := config.Load()
			invalid := strings.ContainsAny(host, "/ ") || host == "host:9092"
			if invalid {
				if err == nil || !strings.Contains(err.Error(), "KAFKA_LOOPBACK_HOST") {
					t.Fatalf("error=%v", err)
				}
				return
			}
			if err != nil || cfg.Kafka.LoopbackHost != host {
				t.Fatalf("config=%+v,error=%v", cfg.Kafka, err)
			}
		})
	}
}
