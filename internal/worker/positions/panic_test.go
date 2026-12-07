package positions

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/mock/gomock"
)

func TestPoolRecoversPanicAndContinuesWithSameWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		recorder := tracetest.NewSpanRecorder()
		traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
		oldMetrics, oldTraces := otel.GetMeterProvider(), otel.GetTracerProvider()
		otel.SetMeterProvider(provider)
		otel.SetTracerProvider(traces)
		t.Cleanup(func() {
			otel.SetMeterProvider(oldMetrics)
			otel.SetTracerProvider(oldTraces)
			if err := provider.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
			if err := traces.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
		q := newTestQueue(t, 2)
		first, second := testTrip(), testTrip()
		assertEnqueue(t, q, first, Queued)
		assertEnqueue(t, q, second, Queued)
		push := NewMockpositionRequester(gomock.NewController(t))
		var failedContext context.Context
		gomock.InOrder(
			push.EXPECT().RequestPosition(gomock.Any(), first.ID, first.DriverID, gomock.Any()).DoAndReturn(func(ctx context.Context, _, _ uuid.UUID, _ string) error {
				failedContext = ctx
				panic("gateway exploded")
			}),
			push.EXPECT().RequestPosition(gomock.Any(), second.ID, second.DriverID, gomock.Any()).DoAndReturn(func(_ context.Context, _, _ uuid.UUID, _ string) error {
				if failedContext.Err() != context.Canceled {
					t.Error("panicked request context was not released")
				}
				return nil
			}),
			push.EXPECT().RequestPosition(gomock.Any(), first.ID, first.DriverID, gomock.Any()).Return(nil),
		)
		var logs bytes.Buffer
		pool := newTestPool(t, q, push, 1, time.Minute, slog.New(slog.NewJSONHandler(&logs, nil)))
		run := startTestPool(t, pool)
		synctest.Wait() // Один воркер обработал обе задачи и снова ждёт очередь.
		if len(q.pending) != 0 || q.Len() != 0 || pool.active.Load() != 0 {
			t.Fatal("panic left queue reservation or active worker")
		}
		metrics := readPoolMetrics(t, reader)
		assertPoolGauges(t, metrics, 0, 0)
		counts, ok := metrics["tripgo.position_requests"].Data.(metricdata.Sum[int64])
		if !ok || len(counts.DataPoints) != 2 {
			t.Fatalf("outcomes=%+v", counts)
		}
		for _, point := range counts.DataPoints {
			result, _ := point.Attributes.Value("result")
			if point.Value != 1 || (result.AsString() != requestError && result.AsString() != requestSuccess) {
				t.Fatalf("outcome=%+v", point)
			}
		}
		durations, ok := metrics["tripgo.position_requests.duration"].Data.(metricdata.Histogram[float64])
		if !ok || len(durations.DataPoints) != 2 {
			t.Fatalf("durations=%+v", durations)
		}
		for _, point := range durations.DataPoints {
			if point.Count != 1 {
				t.Fatalf("duration=%+v", point)
			}
		}
		spans := recorder.Ended()
		if len(spans) != 2 || spans[0].Status().Code != codes.Error || len(spans[0].Events()) != 1 {
			t.Fatalf("panic spans=%+v", spans)
		}
		assertPanicLog(t, logs.String(), first.ID)
		assertEnqueue(t, q, first, Queued) // Отметка снята: ту же поездку можно поставить снова.
		q.Close()
		<-run.done
		if run.err != nil || pool.active.Load() != 0 || len(q.pending) != 0 {
			t.Fatalf("drain error=%v", run.err)
		}
	})
}

func assertPanicLog(t *testing.T, logs string, tripID uuid.UUID) {
	t.Helper()
	errorsLogged := 0
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		if record["level"] == "ERROR" {
			errorsLogged++
			stack, _ := record["stack"].(string)
			if record["trip_id"] != tripID.String() || record["request_id"] == "" || !strings.Contains(stack, "panic_test.go") || !strings.Contains(stack, "panic(") {
				t.Fatalf("panic log=%+v", record)
			}
		}
	}
	if errorsLogged != 1 {
		t.Fatalf("panic logs=%d", errorsLogged)
	}
}
