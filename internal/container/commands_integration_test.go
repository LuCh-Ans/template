//go:build integration

package container

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/LuCh-Ans/template/internal/config"
	kafkatest "github.com/LuCh-Ans/template/internal/testutil/kafka"
)

func commandTestApp(t *testing.T) (*Container, config.Config, func()) {
	t.Helper()
	return commandTestAppWithKafka(t, testKafkaConfig(t))
}

func commandTestAppWithKafka(t *testing.T, kafkaCfg config.KafkaConfig) (*Container, config.Config, func()) {
	t.Helper()
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)
	cfg := config.Config{
		WatchPositions: config.WatchPositionsConfig{BufferSize: 16, SendTimeout: time.Second},
		Consumer:       testConsumerConfig(t), Kafka: kafkaCfg, HTTP: config.HTTPConfig{Addr: testListenAddress, ReadHeaderTimeout: time.Second}, GRPC: config.GRPCConfig{Addr: testListenAddress},
		DB: config.DBConfig{URL: isolatedDatabase(t), MaxConns: 4, ConnectTimeout: time.Second, QueryTimeout: time.Second, MaxConnLifetime: time.Hour}, Telemetry: config.TelemetryConfig{ServiceName: testServiceName, ServiceVersion: testServiceVersion, Endpoint: collector.URL, Protocol: testOTelProtocol, ExportTimeout: time.Second, BatchTimeout: time.Second},
		Positions: config.PositionsConfig{Workers: 1, QueueSize: 4, ScanBatchSize: 100, CheckInterval: time.Hour, StaleAfter: time.Hour}, Push: config.PushConfig{Transport: config.PushTransportHTTP, HTTPURL: collector.URL, RequestTimeout: time.Second}, ShutdownTimeout: 5 * time.Second, IdempotencyTTL: time.Hour,
	}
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
	return app, cfg, closeApp
}

func wireCommand(t *testing.T, topic string) *kgo.Record {
	t.Helper()
	driver := uuid.NewString()
	body, err := json.Marshal(map[string]any{"command_id": uuid.NewString(), "user_id": uuid.NewString(), "driver_id": driver, "start_point": map[string]float64{testLatitudeField: 59.9, testLongitudeField: 30.3}, "end_point": map[string]float64{testLatitudeField: 60, testLongitudeField: 31}, "price": 1450, "issued_at": time.Now().UTC().Format(time.RFC3339Nano)})
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: topic, Partition: 0, Key: []byte(driver), Value: body, Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}}}
}

func TestContainerConsumesCommandsDuplicateDLQAndRestart(t *testing.T) {
	app, cfg, closeApp := commandTestApp(t)
	dlqCfg := cfg.Kafka
	dlqCfg.EventsTopic = cfg.Consumer.DLQTopic
	dlqReader := kafkatest.Reader(t, dlqCfg)
	writer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Kafka.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(writer.Close)
	first, next := wireCommand(t, cfg.Consumer.CommandsTopic), wireCommand(t, cfg.Consumer.CommandsTopic)
	duplicate := *first
	invalid := &kgo.Record{Topic: cfg.Consumer.CommandsTopic, Partition: 0, Key: []byte("bad-command"), Value: []byte("{broken"), Headers: []kgo.RecordHeader{{Key: "custom", Value: []byte("preserved")}}}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := writer.ProduceSync(ctx, first, &duplicate, invalid, next).FirstErr(); err != nil {
		t.Fatal(err)
	}
	// The first delivery predates startup: a new group must consume from the beginning.
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	kafkatest.WaitCommitted(t, cfg.Kafka.Brokers, cfg.Consumer.Group, cfg.Consumer.CommandsTopic, 0, next.Offset+1)
	assertInboxCounts(t, app, 2)
	dead := kafkatest.Read(t, dlqReader, string(invalid.Key))[string(invalid.Key)]
	assertWireDLQ(t, invalid, dead)
	if app.commandConsumer.Lag() != 0 {
		t.Fatal("lag did not drain", app.commandConsumer.Lag())
	}
	closeApp()
	restarted, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), cfg.ShutdownTimeout)
		defer cancel()
		if err := restarted.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := restarted.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	replay := *first
	if err := writer.ProduceSync(ctx, &replay).FirstErr(); err != nil {
		t.Fatal(err)
	}
	kafkatest.WaitCommitted(t, cfg.Kafka.Brokers, cfg.Consumer.Group, cfg.Consumer.CommandsTopic, 0, replay.Offset+1)
	assertInboxCounts(t, restarted, 2)
}

func assertInboxCounts(t *testing.T, app *Container, want int) {
	t.Helper()
	for _, table := range []string{"trips", "processed_commands", "trip_status_history"} {
		var count int
		if err := app.pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != want {
			t.Fatalf("%s count=%d,want %d", table, count, want)
		}
	}
}

func assertWireDLQ(t *testing.T, original, dead *kgo.Record) {
	t.Helper()
	headers := map[string]string{}
	for _, header := range dead.Headers {
		headers[header.Key] = string(header.Value)
	}
	if string(dead.Value) != string(original.Value) || string(dead.Key) != string(original.Key) || headers["custom"] != "preserved" || headers["dlq.reason"] == "" || headers["dlq.error"] == "" || headers["dlq.original_topic"] != original.Topic || headers["dlq.original_partition"] != "0" || headers["dlq.original_offset"] != "2" {
		t.Fatalf("DLQ=%+v,headers=%v", dead, headers)
	}
	if _, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil {
		t.Fatal(err)
	}
}

func TestConsumerUnavailableBrokerDoesNotBlockHTTP(t *testing.T) {
	listener, err := net.Listen("tcp", testListenAddress)
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	kafkaCfg := testKafkaConfig(t)
	kafkaCfg.Brokers = []string{address}
	app, _, _ := commandTestAppWithKafka(t, kafkaCfg)
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(app.Server.Handler)
	t.Cleanup(server.Close)
	command := wireCommand(t, "")
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(command.Value, &payload); err != nil {
		t.Fatal(err)
	}
	delete(payload, "command_id")
	delete(payload, "issued_at")
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/v1/trips", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusCreated {
		t.Fatal("HTTP blocked by unavailable Kafka", response.StatusCode)
	}
	var count int
	if err := app.pool.QueryRow(t.Context(), "SELECT count(*) FROM trips").Scan(&count); err != nil || count != 1 {
		t.Fatalf("count=%d,error=%v", count, err)
	}
}
