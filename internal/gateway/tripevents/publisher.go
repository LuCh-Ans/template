package tripevents

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/infra/kafka"
)

type Publisher struct {
	writer    messageWriter
	topic     string
	tracer    trace.Tracer
	published metric.Int64Counter
	duration  metric.Float64Histogram
}

func New(writer messageWriter, topic string) (*Publisher, error) {
	if writer == nil || topic == "" {
		return nil, fmt.Errorf("event writer and topic are required")
	}
	meter := otel.Meter("trip-service/events")
	published, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("create events metric: %w", err)
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create publish duration metric: %w", err)
	}
	return &Publisher{writer: writer, topic: topic, tracer: otel.Tracer("trip-service/events"), published: published, duration: duration}, nil
}

type completedPayload struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func (p *Publisher) PublishTripCompleted(ctx context.Context, event domain.TripCompletedEvent) (err error) {
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(
		attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", p.topic),
		attribute.String("messaging.message.id", event.EventID.String()),
	))
	started := time.Now()
	defer func() {
		result := "ok"
		if err != nil {
			result = "error"
			span.RecordError(err)
			span.SetStatus(codes.Error, "event publish failed")
		}
		p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", domain.TripCompletedEventType), attribute.String("result", result)))
		p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", p.topic)))
		span.End()
	}()
	value, err := json.Marshal(completedPayload{
		EventID: event.EventID, EventType: domain.TripCompletedEventType, TripID: event.TripID, UserID: event.UserID, DriverID: event.DriverID,
		Price: event.Price, StartedAt: event.StartedAt.UTC(), FinishedAt: event.FinishedAt.UTC(), OccurredAt: event.OccurredAt.UTC(),
	})
	if err != nil {
		return fmt.Errorf("encode trip completed event: %w", err)
	}
	message := kafka.Message{Topic: p.topic, Key: []byte(event.TripID.String()), Value: value, Headers: []kafka.Header{
		{Key: "event_type", Value: []byte(domain.TripCompletedEventType)},
		{Key: "event_id", Value: []byte(event.EventID.String())},
		{Key: "content-type", Value: []byte("application/json")},
	}}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for key, value := range carrier {
		message.Headers = append(message.Headers, kafka.Header{Key: key, Value: []byte(value)})
	}
	if err := p.writer.Publish(ctx, message); err != nil {
		return fmt.Errorf("publish trip completed event: %w", err)
	}
	return nil
}
