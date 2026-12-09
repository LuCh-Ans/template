package grpcapi

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/LuCh-Ans/template/internal/infra/telemetry"
)

func TestUnaryTelemetryAndPanic(t *testing.T) {
	oldTracer, oldMeter, oldPropagator := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator()
	recorder := tracetest.NewSpanRecorder()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetTracerProvider(tracerProvider)
	otel.SetMeterProvider(meterProvider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(oldTracer)
		otel.SetMeterProvider(oldMeter)
		otel.SetTextMapPropagator(oldPropagator)
		ctx := context.WithoutCancel(t.Context())
		if err := tracerProvider.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := meterProvider.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	var logs bytes.Buffer
	observer, err := newObserver(telemetry.NewLogger(&logs, slog.LevelInfo, "trip-service"))
	if err != nil {
		t.Fatal(err)
	}
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("traceparent", parent))
	info := &grpc.UnaryServerInfo{FullMethod: "/tripgo.trip.v1.TripService/GetTrip"}
	for _, panicCall := range []bool{false, true} {
		_, err := observer.unary(ctx, nil, info, func(ctx context.Context, _ any) (any, error) {
			if !trace.SpanContextFromContext(ctx).IsValid() {
				t.Error("handler has no trace context")
			}
			if panicCall {
				panic("gateway exploded")
			}
			return "ok", nil
		})
		if panicCall && status.Code(err) != codes.Internal {
			t.Fatalf("panic error=%v", err)
		}
		if !panicCall && err != nil {
			t.Fatal(err)
		}
	}
	spans := recorder.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans=%d", len(spans))
	}
	for _, span := range spans {
		if span.SpanContext().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" || span.Parent().SpanID().String() != "00f067aa0ba902b7" || span.SpanKind() != trace.SpanKindServer {
			t.Fatalf("incorrect parent: %v", span)
		}
	}
	assertDurationMetrics(t, reader)
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("logs=%s", logs.String())
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[1]), &record); err != nil {
		t.Fatal(err)
	}
	if record["level"] != "ERROR" || record["panic"] != "gateway exploded" || record["trace_id"] != spans[1].SpanContext().TraceID().String() || record["span_id"] != spans[1].SpanContext().SpanID().String() {
		t.Fatalf("panic log=%v", record)
	}
	if stack, ok := record["stack"].(string); !ok || !strings.Contains(stack, "interceptors_test.go") {
		t.Fatalf("missing stack: %v", record)
	}
}

func assertDurationMetrics(t *testing.T, reader *sdkmetric.ManualReader) {
	t.Helper()
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &collected); err != nil {
		t.Fatal(err)
	}
	counts := map[int64]uint64{}
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "rpc.server.duration" {
				continue
			}
			if metric.Unit != "s" {
				t.Errorf("unit=%q", metric.Unit)
			}
			for _, point := range metric.Data.(metricdata.Histogram[float64]).DataPoints {
				code, _ := point.Attributes.Value("rpc.grpc.status_code")
				method, _ := point.Attributes.Value("rpc.method")
				if method.AsString() != "GetTrip" {
					t.Errorf("method=%v", method)
				}
				counts[code.AsInt64()] += point.Count
			}
		}
	}
	if counts[int64(codes.OK)] != 1 || counts[int64(codes.Internal)] != 1 {
		t.Fatalf("counts=%v", counts)
	}
}

type testStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *testStream) Context() context.Context { return s.ctx }

func TestStreamRecover(t *testing.T) {
	observer, err := newObserver(slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	err = observer.stream(nil, &testStream{ctx: t.Context()}, &grpc.StreamServerInfo{FullMethod: "/test/Watch"}, func(any, grpc.ServerStream) error { panic("stream failure") })
	if status.Code(err) != codes.Internal {
		t.Fatalf("stream error=%v", err)
	}
}
