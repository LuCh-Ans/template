package tripevents_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/gateway/tripevents"
	"github.com/LuCh-Ans/template/internal/infra/kafka"
)

const eventsTopic = "trip.events.v1"

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func testEvent() domain.TripCompletedEvent {
	at := time.Date(2026, 12, 9, 12, 0, 0, 123000000, time.FixedZone("MSK", 3*60*60))
	return domain.TripCompletedEvent{EventID: uuid.New(), TripID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 9007199254740993, StartedAt: at, FinishedAt: at.Add(time.Hour), OccurredAt: at.Add(time.Hour)}
}

func TestPublisherContractAndTrace(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	oldTracer, oldPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(oldTracer)
		otel.SetTextMapPropagator(oldPropagator)
		_ = provider.Shutdown(context.WithoutCancel(t.Context()))
	})
	writer := NewMockmessageWriter(gomock.NewController(t))
	publisher, err := tripevents.New(writer, eventsTopic)
	if err != nil {
		t.Fatal(err)
	}
	event := testEvent()
	ctx, parent := provider.Tracer("test").Start(t.Context(), "finish")
	writer.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, message kafka.Message) error {
		assertMessage(t, event, message)
		carrier := propagation.MapCarrier{}
		for _, h := range message.Headers {
			carrier[h.Key] = string(h.Value)
		}
		extracted := trace.SpanContextFromContext(otel.GetTextMapPropagator().Extract(context.Background(), carrier))
		if extracted.SpanID() != trace.SpanContextFromContext(ctx).SpanID() || extracted.TraceFlags() != trace.SpanContextFromContext(ctx).TraceFlags() || extracted.TraceID() != parent.SpanContext().TraceID() {
			t.Error("trace context lost")
		}
		return nil
	})
	if err := publisher.PublishTripCompleted(ctx, event); err != nil {
		t.Fatal(err)
	}
	parent.End()
	spans := exporter.GetSpans()
	if len(spans) != 2 || spans[0].Name != "publish" || spans[0].SpanKind != trace.SpanKindProducer || spans[0].Parent.SpanID() != parent.SpanContext().SpanID() {
		t.Fatalf("spans=%v", spans)
	}
}

func assertMessage(t *testing.T, event domain.TripCompletedEvent, message kafka.Message) {
	t.Helper()
	if message.Topic != eventsTopic || string(message.Key) != event.TripID.String() {
		t.Fatalf("wrong routing: %+v", message)
	}
	var payload struct {
		EventID, EventType, TripID, UserID, DriverID string
		Price                                        int64
		StartedAt, FinishedAt, OccurredAt            time.Time
	}
	// Decode into exact snake_case fields independently of the publisher DTO.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(message.Value, &fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 9 {
		t.Fatalf("fields=%s", message.Value)
	}
	decode := func(key string, target any) {
		t.Helper()
		if err := json.Unmarshal(fields[key], target); err != nil {
			t.Fatal(key, err)
		}
	}
	decode("event_id", &payload.EventID)
	decode("event_type", &payload.EventType)
	decode("trip_id", &payload.TripID)
	decode("user_id", &payload.UserID)
	decode("driver_id", &payload.DriverID)
	decode("price", &payload.Price)
	decode("started_at", &payload.StartedAt)
	decode("finished_at", &payload.FinishedAt)
	decode("occurred_at", &payload.OccurredAt)
	if payload.EventID != event.EventID.String() || payload.EventType != domain.TripCompletedEventType || payload.TripID != event.TripID.String() || payload.UserID != event.UserID.String() || payload.DriverID != event.DriverID.String() || payload.Price != event.Price {
		t.Fatalf("payload=%s", message.Value)
	}
	if !payload.StartedAt.Equal(event.StartedAt) || !payload.FinishedAt.Equal(event.FinishedAt) || !payload.OccurredAt.Equal(event.OccurredAt) || payload.StartedAt.Location() != time.UTC || payload.FinishedAt.Location() != time.UTC || payload.OccurredAt.Location() != time.UTC {
		t.Fatalf("timestamps=%s", message.Value)
	}
	headers := map[string]string{}
	for _, h := range message.Headers {
		if _, duplicate := headers[h.Key]; duplicate {
			t.Error("duplicate header", h.Key)
		}
		headers[h.Key] = string(h.Value)
	}
	if headers["event_id"] != payload.EventID || headers["event_type"] != payload.EventType || headers["content-type"] != "application/json" {
		t.Fatalf("headers=%v", headers)
	}
}

func TestPublisherErrorsAndMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() { otel.SetMeterProvider(previous); _ = provider.Shutdown(context.WithoutCancel(t.Context())) })
	writer := NewMockmessageWriter(gomock.NewController(t))
	publisher, err := tripevents.New(writer, eventsTopic)
	if err != nil {
		t.Fatal(err)
	}
	writer.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)
	if err := publisher.PublishTripCompleted(t.Context(), testEvent()); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("Kafka unavailable")
	writer.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(failure)
	if err := publisher.PublishTripCompleted(t.Context(), testEvent()); !errors.Is(err, failure) {
		t.Fatal("lost cause", err)
	}
	invalid := testEvent()
	invalid.FinishedAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := publisher.PublishTripCompleted(t.Context(), invalid); err == nil {
		t.Fatal("expected encoding error")
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int64{}
	var durations uint64
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			switch instrument.Name {
			case "tripgo.events.published":
				for _, point := range instrument.Data.(metricdata.Sum[int64]).DataPoints {
					result, _ := point.Attributes.Value("result")
					kind, _ := point.Attributes.Value("event_type")
					if point.Attributes.Len() != 2 || kind.AsString() != domain.TripCompletedEventType {
						t.Errorf("attributes=%v", point.Attributes)
					}
					counts[result.AsString()] += point.Value
				}
			case "messaging.publish.duration":
				if instrument.Unit != "s" {
					t.Error("duration unit", instrument.Unit)
				}
				for _, point := range instrument.Data.(metricdata.Histogram[float64]).DataPoints {
					destination, _ := point.Attributes.Value("messaging.destination.name")
					if point.Attributes.Len() != 1 || destination.AsString() != eventsTopic {
						t.Errorf("attributes=%v", point.Attributes)
					}
					durations += point.Count
				}
			}
		}
	}
	if counts["ok"] != 1 || counts["error"] != 2 || durations != 3 {
		t.Fatalf("counts=%v,durations=%d", counts, durations)
	}
}

func TestPublisherRequiresDependencies(t *testing.T) {
	writer := NewMockmessageWriter(gomock.NewController(t))
	if _, err := tripevents.New(nil, eventsTopic); err == nil {
		t.Fatal("accepted nil writer")
	}
	if _, err := tripevents.New(writer, ""); err == nil {
		t.Fatal("accepted empty topic")
	}
}
