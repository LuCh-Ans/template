//go:build integration

package trip_test

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

func TestListStaleTripsBatchBoundaryWithEqualTimes(t *testing.T) {
	store := newIntegrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	err := store.tx.Do(ctx, func(ctx context.Context) error {
		var now time.Time
		if err := store.tx.Executor(ctx).QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
			return err
		}
		activity := now.UTC().Add(-2 * time.Minute)
		want := make([]domain.StaleTrip, 0, 250)
		for i := range 250 {
			trip := integrationTrip()
			trip.StartedAt = activity
			if i%2 == 0 {
				trip.StartedAt = activity.Add(-time.Hour)
				trip.LastPositionAt = &activity
			}
			if err := store.repo.Create(ctx, trip); err != nil {
				return err
			}
			want = append(want, domain.StaleTrip{ID: trip.ID, DriverID: trip.DriverID, LastActivity: activity})
		}
		slices.SortFunc(want, func(a, b domain.StaleTrip) int { return bytes.Compare(a.ID[:], b.ID[:]) })
		var after *domain.StaleTripCursor
		got := make([]domain.StaleTrip, 0, 250)
		for _, count := range []int{100, 100, 50} {
			batch, err := store.repo.ListStaleTrips(ctx, time.Minute, 100, after)
			if err != nil {
				return err
			}
			if len(batch) != count {
				t.Fatalf("batch rows=%d, want %d", len(batch), count)
			}
			got = append(got, batch...)
			last := batch[len(batch)-1]
			after = &domain.StaleTripCursor{LastActivity: last.LastActivity, ID: last.ID}
		}
		if !slices.Equal(got, want) {
			t.Fatal("pagination skipped, duplicated or reordered trips with equal activity")
		}
		empty, err := store.repo.ListStaleTrips(ctx, time.Minute, 100, after)
		if err != nil {
			return err
		}
		if len(empty) != 0 {
			t.Fatal("cursor after last row returned more trips")
		}
		for _, limit := range []int{0, -1} {
			if _, err := store.repo.ListStaleTrips(ctx, time.Minute, limit, nil); err == nil {
				t.Fatalf("invalid limit %d accepted", limit)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
