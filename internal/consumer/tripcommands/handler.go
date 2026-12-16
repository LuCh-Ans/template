package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/LuCh-Ans/template/internal/infra/kafka"
)

type Handler struct {
	creator  tripCreator
	writer   messageWriter
	dlq      string
	logger   *slog.Logger
	tracer   trace.Tracer
	consumed metric.Int64Counter
	duration metric.Float64Histogram
	now      func() time.Time
	timeout  time.Duration
}

func New(creator tripCreator, writer messageWriter, dlq string, logger *slog.Logger, timeout time.Duration) (*Handler, error) {
	if creator == nil || writer == nil || dlq == "" || logger == nil || timeout <= 0 {
		return nil, fmt.Errorf("consumer dependencies are required")
	}
	meter := otel.Meter("trip-service/commands")
	counter, err := meter.Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, err
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return &Handler{creator: creator, writer: writer, dlq: dlq, logger: logger, tracer: otel.Tracer("trip-service/commands"), consumed: counter, duration: duration, now: time.Now, timeout: timeout}, nil
}

func (h *Handler) Handle(ctx context.Context, record kafka.Record) error {
	carrier := propagation.MapCarrier{}
	for _, header := range record.Headers {
		carrier[header.Key] = string(header.Value)
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)
	ctx, span := h.tracer.Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()
	processCtx, cancel := context.WithTimeout(ctx, h.timeout)
	result, reason, cause := h.process(processCtx, record)
	cancel()
	if cause != nil {
		span.RecordError(cause)
		span.SetStatus(codes.Error, "command processing failed")
		if err := h.sendDLQ(ctx, record, reason, cause); err != nil {
			return err
		}
		result = "dlq"
	}
	h.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return nil
}

func (h *Handler) process(ctx context.Context, record kafka.Record) (result, reason string, err error) {
	defer func() {
		if value := recover(); value != nil {
			reason = "panic"
			err = &panicError{value: value, stack: debug.Stack()}
		}
	}()
	input, err := decode(record.Value)
	if err != nil {
		return "", "invalid_command", err
	}
	keyID, keyErr := uuid.ParseBytes(record.Key)
	if keyErr != nil || keyID != input.DriverID {
		return "", "invalid_key", fmt.Errorf("command key must match driver_id")
	}
	_, created, err := h.creator.CreateTrip(ctx, input)
	if err != nil {
		return "", "processing_error", err
	}
	if !created {
		return "duplicate", "", nil
	}
	return "ok", "", nil
}

func (h *Handler) sendDLQ(ctx context.Context, record kafka.Record, reason string, cause error) error {
	headers := make([]kafka.Header, 0, len(record.Headers)+6)
	for _, header := range record.Headers {
		if len(header.Key) < 4 || header.Key[:4] != "dlq." {
			headers = append(headers, header)
		}
	}
	headers = append(headers, []kafka.Header{
		{Key: "dlq.reason", Value: []byte(reason)},
		{Key: "dlq.error", Value: []byte(cause.Error())},
		{Key: "dlq.original_topic", Value: []byte(record.Topic)},
		{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(record.Partition), 10))},
		{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
		{Key: "dlq.occurred_at", Value: []byte(h.now().UTC().Format(time.RFC3339Nano))},
	}...)
	started := time.Now()
	err := h.writer.Publish(ctx, kafka.Message{Topic: h.dlq, Key: record.Key, Value: record.Value, Headers: headers})
	h.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", h.dlq)))
	if err != nil {
		h.logger.ErrorContext(ctx, "DLQ publication failed", "error", err, "reason", reason, "original_topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
		return fmt.Errorf("publish DLQ: %w", err)
	}
	attrs := []any{"reason", reason, "error", cause, "original_topic", record.Topic, "partition", record.Partition, "offset", record.Offset}
	var recovered *panicError
	if errors.As(cause, &recovered) {
		attrs = append(attrs, "stack", string(recovered.stack))
	}
	h.logger.ErrorContext(ctx, "command sent to DLQ", attrs...)
	return nil
}

type panicError struct {
	value any
	stack []byte
}

func (e *panicError) Error() string { return fmt.Sprintf("command handler panic: %v", e.value) }
