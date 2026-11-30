//go:build integration

package trip_test

import (
	"context"
	"slices"
	"testing"
	"time"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

func TestListStaleTrips(t *testing.T) {
	store := newIntegrationStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err := store.tx.Do(ctx, func(ctx context.Context) error {
		var now time.Time
		if err := store.tx.Executor(ctx).QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
			return err
		}
		now = now.UTC()
		started := now.Add(-5 * time.Minute)
		old := now.Add(-2 * time.Minute)
		fresh := now.Add(-30 * time.Second)
		threshold := now.Add(-time.Minute)

		first, second, recent, justStarted := integrationTrip(), integrationTrip(), integrationTrip(), integrationTrip()
		atThreshold, completed := integrationTrip(), integrationTrip()
		first.StartedAt, second.StartedAt, recent.StartedAt = started, started, started
		second.LastPositionAt, recent.LastPositionAt = &old, &fresh
		justStarted.StartedAt, atThreshold.StartedAt = fresh, threshold
		completed.StartedAt, completed.Status, completed.FinishedAt = started, domain.StatusCompleted, &old
		for _, trip := range []domain.Trip{second, recent, completed, first, justStarted, atThreshold} {
			if err := store.repo.Create(ctx, trip); err != nil {
				return err
			}
		}

		got, err := store.repo.ListStaleTrips(ctx, time.Minute, 100, nil)
		if err != nil {
			return err
		}
		want := []domain.StaleTrip{
			{ID: first.ID, DriverID: first.DriverID, LastActivity: started},
			{ID: second.ID, DriverID: second.DriverID, LastActivity: old},
		}
		if !slices.Equal(got, want) {
			t.Errorf("stale trips = %+v, want %+v", got, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
