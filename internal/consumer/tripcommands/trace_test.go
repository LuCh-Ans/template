package tripcommands

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/infra/kafka"
	"github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

func TestConsumerContinuesW3CTrace(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previous, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		otel.SetTextMapPropagator(propagator)
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	ctrl := gomock.NewController(t)
	creator := NewMocktripCreator(ctrl)
	writer := NewMockmessageWriter(ctrl)
	handler, err := New(creator, writer, testDLQ, slog.New(slog.NewJSONHandler(io.Discard, nil)), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, parent := provider.Tracer("upstream").Start(t.Context(), "publish", trace.WithSpanKind(trace.SpanKindProducer))
	record := validCommand(t)
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for key, value := range carrier {
		record.Headers = append(record.Headers, kafka.Header{Key: key, Value: []byte(value)})
	}
	creator.EXPECT().CreateTrip(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ create.CreateTripInput) (domain.Trip, bool, error) {
		if trace.SpanContextFromContext(ctx).TraceID() != parent.SpanContext().TraceID() {
			t.Error("new trace instead of continuation")
		}
		_, span := provider.Tracer("database").Start(ctx, "INSERT trips")
		span.End()
		return domain.Trip{}, true, nil
	})
	if err := handler.Handle(t.Context(), record); err != nil {
		t.Fatal(err)
	}
	parent.End()
	spans := exporter.GetSpans()
	if len(spans) != 3 || spans[1].Name != "consume" || spans[1].SpanKind != trace.SpanKindConsumer || spans[1].Parent.SpanID() != parent.SpanContext().SpanID() || spans[0].Parent.SpanID() != spans[1].SpanContext.SpanID() {
		t.Fatalf("spans=%v", spans)
	}
}
