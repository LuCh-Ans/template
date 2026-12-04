package positions

import (
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

func batchTrips(count int) []domain.StaleTrip {
	trips := make([]domain.StaleTrip, count)
	for i := range trips {
		trips[i] = testTrip()
		clear(trips[i].ID[:])
		binary.BigEndian.PutUint64(trips[i].ID[8:], uint64(i+1))
	}
	return trips
}

func cursorAfter(trip domain.StaleTrip) *domain.StaleTripCursor {
	return &domain.StaleTripCursor{LastActivity: trip.LastActivity, ID: trip.ID}
}

func TestScannerReadsThreeBatches(t *testing.T) {
	h := newScannerHarnessWithBatch(t, 300, 100)
	trips := batchTrips(250)
	gomock.InOrder(
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, nil).Return(trips[:100], nil),
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, cursorAfter(trips[99])).Return(trips[100:200], nil),
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, cursorAfter(trips[199])).Return(trips[200:], nil),
	)
	h.tick(t)
	if h.queue.Len() != 250 {
		t.Fatalf("buffered=%d, want 250", h.queue.Len())
	}
	h.queue.Close()
	for _, want := range trips {
		job, ok := h.queue.next(t.Context())
		if !ok || job.trip != want {
			t.Fatalf("FIFO task=%+v, want %+v", job, want)
		}
		h.queue.finish(job)
	}
}

func TestScannerStopsOnFirstDropAndRestartsFromBeginning(t *testing.T) {
	h := newScannerHarnessWithBatch(t, 50, 100)
	trips := batchTrips(100)
	// Любой запрос второй страницы будет неожиданным вызовом mock.
	h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, nil).Return(trips, nil).Times(2)
	h.tick(t)
	if h.queue.Len() != 50 || len(h.queue.pending) != 50 {
		t.Fatal("overflow changed queue capacity or reserved a dropped trip")
	}
	h.tick(t)
	if h.queue.Len() != 50 || len(h.queue.pending) != 50 {
		t.Fatal("next tick duplicated pending tasks")
	}
}

func TestScannerFullBatchChecksForEnd(t *testing.T) {
	h := newScannerHarnessWithBatch(t, 2, 2)
	trips := batchTrips(2)
	gomock.InOrder(
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 2, nil).Return(trips, nil),
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 2, cursorAfter(trips[1])).Return(nil, nil),
	)
	h.tick(t)
	if h.queue.Len() != 2 {
		t.Fatal("full last batch was not enqueued")
	}
}

func TestScannerBatchErrorDoesNotKeepCursorForNextTick(t *testing.T) {
	h := newScannerHarnessWithBatch(t, 300, 100)
	trips := batchTrips(100)
	gomock.InOrder(
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, nil).Return(trips, nil),
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, cursorAfter(trips[99])).Return(nil, errors.New("next page unavailable")),
		h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, nil).Return(nil, nil),
	)
	h.tick(t)
	h.tick(t)
	if h.queue.Len() != 100 {
		t.Fatal("successful batch was lost on a subsequent query error")
	}
}

func TestScannerRowsReadHistogram(t *testing.T) {
	for _, tt := range []struct {
		name      string
		queueSize int
		rows      int
		fail      bool
	}{
		{"empty", 300, 0, false},
		{"three batches", 300, 250, false},
		{"overflow reads only first batch", 50, 250, false},
		{"query failure", 300, 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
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
			h := newScannerHarnessWithBatch(t, tt.queueSize, 100)
			trips := batchTrips(tt.rows)
			want := tt.rows
			switch {
			case tt.fail:
				h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, nil).Return(nil, errors.New("database unavailable"))
			case tt.rows == 0:
				h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, nil).Return(nil, nil)
			case tt.queueSize < 100:
				h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, nil).Return(trips[:100], nil)
				want = 100 // Даже если поставили 50, SQL уже прочитал порцию из 100.
			default:
				gomock.InOrder(
					h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, nil).Return(trips[:100], nil),
					h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, cursorAfter(trips[99])).Return(trips[100:200], nil),
					h.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute, 100, cursorAfter(trips[199])).Return(trips[200:], nil),
				)
			}
			h.tick(t)
			var data metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &data); err != nil {
				t.Fatal(err)
			}
			found := false
			for _, scope := range data.ScopeMetrics {
				for _, instrument := range scope.Metrics {
					if instrument.Name != "tripgo.stale_checks.rows_read" {
						continue
					}
					found = true
					histogram, ok := instrument.Data.(metricdata.Histogram[int64])
					if !ok || len(histogram.DataPoints) != 1 {
						t.Fatalf("invalid rows histogram: %+v", instrument)
					}
					point := histogram.DataPoints[0]
					if point.Count != 1 || point.Sum != int64(want) || point.Attributes.Len() != 0 {
						t.Fatalf("rows read=%+v, want single observation %d", point, want)
					}
				}
			}
			if !found {
				t.Fatal("rows_read histogram missing")
			}
		})
	}
}

func TestScannerRejectsInvalidBatchSize(t *testing.T) {
	for _, size := range []int{0, -1} {
		if _, err := NewScanner(nil, newTestQueue(t, 1), time.Minute, size, quietLogger()); err == nil {
			t.Fatalf("invalid batch size %d accepted", size)
		}
	}
}
