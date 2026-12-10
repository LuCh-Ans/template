package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/LuCh-Ans/template/internal/config"
)

func TestTelemetryTiming(t *testing.T) {
	const timeoutKey = "OTEL_EXPORTER_OTLP_TIMEOUT"
	setRequiredEnv(t)
	for _, tc := range []struct {
		name, timeout, delay, badKey string
		wantTimeout, wantDelay       time.Duration
	}{
		{"defaults", "", "", "", 2 * time.Second, time.Second},
		{"custom", "3500", "250", "", 3500 * time.Millisecond, 250 * time.Millisecond},
		{"zero timeout", "0", "1000", timeoutKey, 0, 0},
		{"negative delay", "2000", "-1", "OTEL_BSP_SCHEDULE_DELAY", 0, 0},
		{"invalid timeout", "2s", "1000", timeoutKey, 0, 0},
		{"overflow", "99999999999999999999", "1000", timeoutKey, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(timeoutKey, tc.timeout)
			t.Setenv("OTEL_BSP_SCHEDULE_DELAY", tc.delay)
			cfg, err := config.Load()
			if tc.badKey != "" {
				if err == nil || !strings.Contains(err.Error(), tc.badKey) {
					t.Fatalf("error = %v, want %s", err, tc.badKey)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Telemetry.ExportTimeout != tc.wantTimeout || cfg.Telemetry.BatchTimeout != tc.wantDelay {
				t.Fatalf("unexpected timing: %+v", cfg.Telemetry)
			}
		})
	}
}

func setRequiredEnv(t *testing.T) {
	t.Helper()
	t.Setenv("WATCH_POSITION_BUFFER_SIZE", "")
	t.Setenv("WATCH_POSITION_SEND_TIMEOUT", "")
	t.Setenv("HTTP_ADDR", ":8080")
	t.Setenv("GRPC_ADDR", ":9091")
	t.Setenv("DATABASE_URL", "postgres://localhost/test")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
	for _, key := range []string{"TRIP_COMMANDS_TOPIC", "TRIP_COMMANDS_DLQ_TOPIC", "CONSUMER_GROUP", "CONSUMER_WORKERS", "CONSUMER_BATCH_SIZE", "CONSUMER_PROCESSING_TIMEOUT", "CONSUMER_COMMIT_TIMEOUT", "CONSUMER_LAG_INTERVAL"} {
		t.Setenv(key, "")
	}
	t.Setenv("KAFKA_LOOPBACK_HOST", "")
	t.Setenv(testBrokersKey, testKafkaBrokers)
	t.Setenv(testTopicKey, "trip.events.v1")
	t.Setenv("KAFKA_PUBLISH_TIMEOUT", "2s")
	t.Setenv("PUSH_TRANSPORT", config.PushTransportHTTP)
	t.Setenv("PUSH_GRPC_ADDR", "")
	t.Setenv("PUSH_HTTP_URL", "http://localhost:8090")
}

func TestPositionConfig(t *testing.T) {
	setRequiredEnv(t)
	const (
		checkInterval  = "POSITION_CHECK_INTERVAL"
		staleAfter     = "POSITION_STALE_AFTER"
		workers        = "POSITION_WORKERS"
		queueSize      = "POSITION_QUEUE_SIZE"
		batchSize      = "POSITION_SCAN_BATCH_SIZE"
		requestTimeout = "PUSH_REQUEST_TIMEOUT"
		pushURL        = "PUSH_HTTP_URL"
	)

	for _, key := range []string{checkInterval, staleAfter, workers, queueSize, batchSize, requestTimeout} {
		t.Setenv(key, "")
	}

	t.Run("defaults", func(t *testing.T) {
		cfg, err := config.Load()
		if err != nil {
			t.Fatal(err)
		}
		want := config.PositionsConfig{CheckInterval: 30 * time.Second, StaleAfter: time.Minute, Workers: 4, QueueSize: 100, ScanBatchSize: 100}
		if cfg.Positions != want || cfg.Push.RequestTimeout != time.Second {
			t.Fatalf("unexpected defaults: %+v, %+v", cfg.Positions, cfg.Push)
		}
	})

	t.Run("overrides", func(t *testing.T) {
		t.Setenv(checkInterval, "5s")
		t.Setenv(staleAfter, "10s")
		t.Setenv(workers, "2")
		t.Setenv(queueSize, "8")
		t.Setenv(batchSize, "25")
		t.Setenv(requestTimeout, "250ms")
		t.Setenv(pushURL, "https://push.example")
		cfg, err := config.Load()
		if err != nil {
			t.Fatal(err)
		}
		wantPositions := config.PositionsConfig{CheckInterval: 5 * time.Second, StaleAfter: 10 * time.Second, Workers: 2, QueueSize: 8, ScanBatchSize: 25}
		wantPush := config.PushConfig{Transport: config.PushTransportHTTP, HTTPURL: "https://push.example", RequestTimeout: 250 * time.Millisecond}
		if cfg.Positions != wantPositions || cfg.Push != wantPush {
			t.Fatalf("unexpected overrides: %+v, %+v", cfg.Positions, cfg.Push)
		}
	})

	for _, tc := range []struct{ key, value string }{
		{checkInterval, "0s"},
		{staleAfter, "bad"},
		{workers, "0"},
		{queueSize, "-1"},
		{batchSize, "0"},
		{batchSize, "-1"},
		{batchSize, "bad"},
		{batchSize, "2147483648"},
		{requestTimeout, "-1s"},
		{pushURL, ""},
		{pushURL, "localhost:8090"},
		{pushURL, "ftp://push.example"},
	} {
		t.Run(tc.key+"/"+tc.value, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			if _, err := config.Load(); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("error = %v, want %s", err, tc.key)
			}
		})
	}
}

func TestGRPCConfig(t *testing.T) {
	for _, tc := range []struct {
		name    string
		addr    string
		wantErr bool
	}{
		{name: "configured", addr: ":9091"},
		{name: "custom address", addr: "127.0.0.1:19091"},
		{name: "missing address", addr: "", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("GRPC_ADDR", tc.addr)

			cfg, err := config.Load()
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), "GRPC_ADDR") {
					t.Fatalf("error = %v, want GRPC_ADDR error", err)
				}
				return
			}

			if err != nil {
				t.Fatal(err)
			}
			if cfg.GRPC.Addr != tc.addr {
				t.Fatalf("GRPC address = %q, want %q", cfg.GRPC.Addr, tc.addr)
			}
		})
	}
}
