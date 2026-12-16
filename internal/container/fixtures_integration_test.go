//go:build integration

package container

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/LuCh-Ans/template/internal/config"
)

func testAppConfig(t *testing.T, kafkaConfig config.KafkaConfig) config.Config {
	t.Helper()
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)
	return config.Config{
		WatchPositions:  config.WatchPositionsConfig{BufferSize: 16, SendTimeout: time.Second},
		Consumer:        testConsumerConfig(t),
		Kafka:           kafkaConfig,
		HTTP:            config.HTTPConfig{Addr: testListenAddress, ReadHeaderTimeout: time.Second},
		GRPC:            config.GRPCConfig{Addr: testListenAddress},
		DB:              config.DBConfig{URL: isolatedDatabase(t), MaxConns: 4, ConnectTimeout: time.Second, QueryTimeout: time.Second, MaxConnLifetime: time.Hour},
		Telemetry:       config.TelemetryConfig{ServiceName: testServiceName, ServiceVersion: testServiceVersion, Endpoint: collector.URL, Protocol: testOTelProtocol, ExportTimeout: time.Second, BatchTimeout: time.Second},
		Positions:       config.PositionsConfig{Workers: 1, QueueSize: 4, ScanBatchSize: 100, CheckInterval: time.Hour, StaleAfter: time.Hour},
		Push:            config.PushConfig{Transport: config.PushTransportHTTP, HTTPURL: collector.URL, RequestTimeout: time.Second},
		ShutdownTimeout: 5 * time.Second, IdempotencyTTL: time.Hour,
	}
}

func newTestApp(t *testing.T, cfg config.Config) (*Container, func()) {
	t.Helper()
	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	closeApp := func() {
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), cfg.ShutdownTimeout)
			defer cancel()
			if err := app.Close(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(closeApp)
	return app, closeApp
}
