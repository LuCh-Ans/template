//go:build integration

package trip_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/gateway/push"
	"github.com/LuCh-Ans/template/internal/infra/telemetry"
	"github.com/LuCh-Ans/template/internal/repository/trip"
	"github.com/LuCh-Ans/template/internal/usecase/trip/listpositions"
	"github.com/LuCh-Ans/template/internal/usecase/trip/saveposition"
	"github.com/LuCh-Ans/template/internal/worker/positions"
)

func integrationPositionMetrics(t *testing.T, repo *trip.TripRepository) (*telemetry.TripMetrics, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	metrics, err := telemetry.NewTripMetrics(repo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		if err := metrics.Close(); err != nil {
			t.Error(err)
		}
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return metrics, reader
}

func assertCancellationOutcome(t *testing.T, reader *sdkmetric.ManualReader, want int64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	var got int64
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name == "tripgo.position_requests.duration" {
				t.Fatal("cancellation recorded Push duration")
			}
			if instrument.Name != "tripgo.position_requests" {
				continue
			}
			counter, ok := instrument.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("counter=%+v", instrument)
			}
			for _, point := range counter.DataPoints {
				result, _ := point.Attributes.Value("result")
				if result.AsString() != "cancelled" {
					t.Fatalf("unexpected outcome=%+v", point)
				}
				got += point.Value
			}
		}
	}
	if got != want {
		t.Fatalf("cancelled=%d,want %d", got, want)
	}
}

func TestSavePosition(t *testing.T) {
	store := newIntegrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	trip := integrationTrip()
	if err := store.repo.Create(ctx, trip); err != nil {
		t.Fatal(err)
	}
	latest := trip.StartedAt.Add(time.Minute)
	queue, err := positions.NewQueue(4)
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	stale := domain.StaleTrip{ID: trip.ID, DriverID: trip.DriverID}
	metrics, reader := integrationPositionMetrics(t, store.repo)
	useCase := saveposition.New(store.tx, store.repo, queue, metrics, store.streams, func() time.Time { return latest })
	position := domain.Position{
		TripID: trip.ID, Coordinates: domain.Point{Latitude: 59.93, Longitude: 30.3},
		RecordedAt: latest,
	}
	for i, at := range []time.Time{latest, latest.Add(-time.Second)} {
		if result, evicted := queue.TryEnqueue(stale, trace.SpanContext{}); result != positions.Queued || evicted != nil {
			t.Fatalf("previous successful save did not cancel waiting task: %s", result)
		}
		position.RecordedAt = at
		saved, err := useCase.SavePosition(ctx, position)
		if err != nil || saved.ID <= 0 || saved.TripID != trip.ID ||
			saved.Coordinates != position.Coordinates || !saved.RecordedAt.Equal(at) {
			t.Fatalf("SavePosition = %+v, %v", saved, err)
		}
		assertCancellationOutcome(t, reader, int64(i+1))
	}
	// Повторная координата без ожидающей задачи не создаёт новый cancelled.
	if _, err := useCase.SavePosition(ctx, position); err != nil {
		t.Fatal(err)
	}
	assertCancellationOutcome(t, reader, 2)
	if result, evicted := queue.TryEnqueue(stale, trace.SpanContext{}); result != positions.Queued || evicted != nil {
		t.Fatalf("successful save did not cancel waiting task: %s", result)
	}

	// This constraint rejects a valid domain point only at the INSERT.
	if _, err := store.pool.Exec(ctx, "ALTER TABLE trip_positions ADD CHECK (latitude <> 0)"); err != nil {
		t.Fatal(err)
	}
	rejected := position
	rejected.RecordedAt = latest.Add(time.Second)
	rejected.Coordinates.Latitude = 0
	var pgErr *pgconn.PgError
	if _, err := useCase.SavePosition(ctx, rejected); !errors.As(err, &pgErr) || pgErr.Code != "23514" {
		t.Fatalf("expected INSERT check violation, got %v", err)
	}
	if result, evicted := queue.TryEnqueue(stale, trace.SpanContext{}); result != positions.Duplicate || evicted != nil {
		t.Fatalf("failed save cancelled waiting task: %s", result)
	}

	assertCancellationOutcome(t, reader, 2) // Ошибка INSERT откатила транзакцию: отмены нет.
	got, err := store.repo.GetByID(ctx, trip.ID)
	if err != nil || got.LastPositionAt == nil || !got.LastPositionAt.Equal(latest) {
		t.Fatalf("last position = %v, %v, want %v", got.LastPositionAt, err, latest)
	}

	if _, updated, err := store.repo.FinishActive(ctx, trip.ID, latest); err != nil || !updated {
		t.Fatalf("FinishActive = %v, %v", updated, err)
	}
	if _, err := useCase.SavePosition(ctx, position); !errors.Is(err, domain.ErrTripCompleted) {
		t.Fatalf("completed trip: %v", err)
	}
	position.TripID = uuid.New()
	if _, err := useCase.SavePosition(ctx, position); !errors.Is(err, domain.ErrTripNotFound) {
		t.Fatalf("missing trip: %v", err)
	}
	var count int
	if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM trip_positions").Scan(&count); err != nil || count != 3 {
		t.Fatalf("stored positions = %d, %v, want 3", count, err)
	}
}

func TestListPositions(t *testing.T) {
	store := newIntegrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	trip := integrationTrip()
	useCase := listpositions.New(store.repo)
	if _, err := useCase.ListPositions(ctx, trip.ID, domain.PositionFilter{}); !errors.Is(err, domain.ErrTripNotFound) {
		t.Fatalf("missing trip: %v", err)
	}
	if err := store.repo.Create(ctx, trip); err != nil {
		t.Fatal(err)
	}
	if got, err := useCase.ListPositions(ctx, trip.ID, domain.PositionFilter{}); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty route = %+v, %v, want a non-nil empty slice", got, err)
	}

	early := trip.StartedAt.Add(time.Second)
	later := early.Add(time.Second)
	queue, err := positions.NewQueue(1)
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	metrics, _ := integrationPositionMetrics(t, store.repo)
	save := saveposition.New(store.tx, store.repo, queue, metrics, store.streams, func() time.Time { return later })
	inserted := make([]domain.Position, 0, 3)
	for _, at := range []time.Time{later, early, early} {
		saved, err := save.SavePosition(ctx, domain.Position{TripID: trip.ID, RecordedAt: at})
		if err != nil {
			t.Fatal(err)
		}
		inserted = append(inserted, saved)
	}
	if _, updated, err := store.repo.FinishActive(ctx, trip.ID, later); err != nil || !updated {
		t.Fatalf("FinishActive = %v, %v", updated, err)
	}

	got, err := useCase.ListPositions(ctx, trip.ID, domain.PositionFilter{})
	if err != nil {
		t.Fatal(err)
	}
	want := []domain.Position{inserted[1], inserted[2], inserted[0]}
	if !slices.Equal(got, want) {
		t.Fatalf("completed trip route = %+v, want %+v", got, want)
	}
}

func TestSavePositionDoesNotCancelRunningPush(t *testing.T) {
	store := newIntegrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	trip := integrationTrip()
	if err := store.repo.Create(ctx, trip); err != nil {
		t.Fatal(err)
	}
	metrics, reader := integrationPositionMetrics(t, store.repo)
	entered, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	gateway, err := push.New(server.URL, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()
	queue, err := positions.NewQueue(1)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := positions.NewPool(queue, gateway, 1, 5*time.Second, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	poolCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- pool.Run(poolCtx) }()
	defer func() {
		close(release)
		queue.Close()
		stop()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	}()
	stale := domain.StaleTrip{ID: trip.ID, DriverID: trip.DriverID}
	if result, _ := queue.TryEnqueue(stale, trace.SpanContext{}); result != positions.Queued {
		t.Fatal(result)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("Push did not start")
	}
	at := trip.StartedAt.Add(time.Minute)
	usecase := saveposition.New(store.tx, store.repo, queue, metrics, store.streams, func() time.Time { return at })
	position := domain.Position{TripID: trip.ID, RecordedAt: at}
	if _, err := usecase.SavePosition(ctx, position); err != nil {
		t.Fatal(err)
	}
	assertCancellationOutcome(t, reader, 0) // Выполняемый Push ещё заблокирован, cancelled и duration отсутствуют.
	if result, _ := queue.TryEnqueue(stale, trace.SpanContext{}); result != positions.Duplicate {
		t.Fatal("running reservation removed")
	}
}
