package positions

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

func TestQueuePriorityAcrossEnqueues(t *testing.T) {
	q := newTestQueue(t, 3)
	first, oldest, middle := testTrip(), testTrip(), testTrip()
	oldest.LastActivity = first.LastActivity.Add(-2 * time.Minute)
	middle.LastActivity = first.LastActivity.Add(-time.Minute)
	for _, trip := range []domain.StaleTrip{first, oldest, middle} {
		assertEnqueue(t, q, trip, Queued)
	}
	q.Close()
	for _, want := range []domain.StaleTrip{oldest, middle, first} {
		job, ok := q.next(t.Context())
		if !ok || job.trip != want {
			t.Fatalf("got %+v, want %+v", job, want)
		}
		q.finish(job)
	}
	if _, ok := q.next(t.Context()); ok {
		t.Fatal("drained queue returned a task")
	}
}

func TestQueueEvictsFreshestAndReleasesDeduplication(t *testing.T) {
	q := newTestQueue(t, 3)
	defer q.Close()
	oldest, freshest, middle, incoming := testTrip(), testTrip(), testTrip(), testTrip()
	middle.LastActivity = oldest.LastActivity.Add(time.Minute)
	freshest.LastActivity = oldest.LastActivity.Add(2 * time.Minute)
	incoming.LastActivity = oldest.LastActivity.Add(-time.Minute)
	for _, trip := range []domain.StaleTrip{oldest, freshest, middle} {
		assertEnqueue(t, q, trip, Queued)
	}
	oldJob := q.pending[freshest.ID]
	if result, evicted := q.TryEnqueue(incoming, trace.SpanContext{}); result != Queued || evicted == nil || *evicted != freshest {
		t.Fatalf("result=%s, evicted=%+v", result, evicted)
	}
	if q.Len() != 3 || len(q.pending) != 3 {
		t.Fatal("eviction changed capacity or retained deduplication")
	}
	assertEnqueue(t, q, freshest, Dropped) // Она свежее всех оставшихся; это не duplicate.
	assertEnqueue(t, q, incoming, Duplicate)
	q.Cancel(middle.ID) // Удаление после перестроения кучи должно освобождать верное место.
	assertEnqueue(t, q, freshest, Queued)
	q.finish(oldJob) // Завершение старого экземпляра не удаляет новую постановку.
	assertEnqueue(t, q, freshest, Duplicate)
	for _, want := range []domain.StaleTrip{incoming, oldest, freshest} {
		job, ok := q.next(t.Context())
		if !ok || job.trip != want {
			t.Fatalf("got %+v, want %+v", job, want)
		}
		q.finish(job)
	}
}

func TestQueueDoesNotEvictRunningTask(t *testing.T) {
	q := newTestQueue(t, 1)
	defer q.Close()
	running, waiting, older := testTrip(), testTrip(), testTrip()
	assertEnqueue(t, q, running, Queued)
	job, ok := q.next(t.Context())
	if !ok {
		t.Fatal("missing running task")
	}
	assertEnqueue(t, q, waiting, Queued)
	older.LastActivity = waiting.LastActivity.Add(-time.Minute)
	result, evicted := q.TryEnqueue(older, trace.SpanContext{})
	if result != Queued || evicted == nil || *evicted != waiting {
		t.Fatalf("evicted=%+v", evicted)
	}
	q.Cancel(running.ID)
	assertEnqueue(t, q, running, Duplicate)
	q.finish(job)
	if q.Len() != 1 {
		t.Fatal("running task consumed waiting capacity")
	}
}

func TestScannerAccountsForEvictionAndStopsTick(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		if err := provider.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	})
	h := newScannerHarnessWithBatch(t, 1, 2)
	fresh, old, later := testTrip(), testTrip(), testTrip()
	old.LastActivity = fresh.LastActivity.Add(-time.Minute)
	gomock.InOrder(
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 2, nil).Return([]domain.StaleTrip{fresh}, nil),
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 2, nil).Return([]domain.StaleTrip{old, later}, nil),
	)
	h.tick(t)
	h.tick(t) // Вытеснение — dropped: later не ставится, второй страницы нет.
	counters := collectCounters(t, reader)
	if counters["tripgo.stale_checks"]["queued"] != 2 || counters["tripgo.stale_checks"]["dropped"] != 1 || counters["tripgo.position_requests"]["dropped"] != 1 {
		t.Fatalf("eviction counters=%+v", counters)
	}
	found := false
	for _, line := range strings.Split(strings.TrimSpace(h.logs.String()), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		if record["level"] == "WARN" {
			if record["trip_id"] != fresh.ID.String() {
				t.Fatalf("logged wrong evicted trip: %+v", record)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("eviction did not log Warn")
	}
	job, ok := h.queue.next(t.Context())
	if !ok || job.trip != old {
		t.Fatalf("old trip missing: %+v", job)
	}
	h.queue.finish(job)
	if h.queue.Len() != 0 {
		t.Fatal("scan continued after eviction")
	}
}

func TestPoolPrioritizesOlderTripFromNextTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newScannerHarness(t, 3)
		blocker, fresh, old := testTrip(), testTrip(), testTrip()
		old.LastActivity = fresh.LastActivity.Add(-time.Minute)
		gomock.InOrder(
			h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, testBatchSize, nil).Return([]domain.StaleTrip{blocker}, nil),
			h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, testBatchSize, nil).Return([]domain.StaleTrip{fresh}, nil),
			h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, testBatchSize, nil).Return([]domain.StaleTrip{old}, nil),
		)
		push := NewMockpositionRequester(gomock.NewController(t))
		release := make(chan struct{})
		gomock.InOrder(
			push.EXPECT().RequestPosition(gomock.Any(), blocker.ID, blocker.DriverID, gomock.Any()).DoAndReturn(func(_ context.Context, _, _ uuid.UUID, _ string) error { <-release; return nil }),
			push.EXPECT().RequestPosition(gomock.Any(), old.ID, old.DriverID, gomock.Any()).Return(nil),
			push.EXPECT().RequestPosition(gomock.Any(), fresh.ID, fresh.DriverID, gomock.Any()).Return(nil),
		)
		pool := newTestPool(t, h.queue, push, 1, time.Minute, quietLogger())
		run := startTestPool(t, pool)
		h.tick(t)
		synctest.Wait()
		h.tick(t)
		h.tick(t)
		h.cancel()
		<-h.done
		close(release)
		<-run.done
		if run.err != nil || h.queue.Len() != 0 || len(h.queue.pending) != 0 {
			t.Fatalf("drain error=%v", run.err)
		}
	})
}
