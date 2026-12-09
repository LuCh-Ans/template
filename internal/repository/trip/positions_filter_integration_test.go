//go:build integration

package trip_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/usecase/trip/listpositions"
)

func TestListPositionsFilteredBoundariesAndLimit(t *testing.T) {
	store := newIntegrationStore(t)
	trip, other := integrationTrip(), integrationTrip()
	for _, value := range []domain.Trip{trip, other} {
		if err := store.repo.Create(t.Context(), value); err != nil {
			t.Fatal(err)
		}
	}
	at := trip.StartedAt
	inserted := make([]domain.Position, 0, 4)
	for _, when := range []time.Time{at.Add(2 * time.Second), at, at, at.Add(time.Second)} {
		position, err := store.repo.InsertPosition(t.Context(), domain.Position{TripID: trip.ID, RecordedAt: when})
		if err != nil {
			t.Fatal(err)
		}
		inserted = append(inserted, position)
	}
	if _, err := store.repo.InsertPosition(t.Context(), domain.Position{TripID: other.ID, RecordedAt: at}); err != nil {
		t.Fatal(err)
	}
	end, missing := at.Add(time.Second), at.Add(time.Hour)
	for _, tc := range []struct {
		name   string
		id     uuid.UUID
		filter domain.PositionFilter
		want   []domain.Position
	}{
		{"all sorted", trip.ID, domain.PositionFilter{}, []domain.Position{inserted[1], inserted[2], inserted[3], inserted[0]}},
		{"inclusive range", trip.ID, domain.PositionFilter{From: &at, To: &end}, []domain.Position{inserted[1], inserted[2], inserted[3]}},
		{"same instant", trip.ID, domain.PositionFilter{From: &at, To: &at}, []domain.Position{inserted[1], inserted[2]}},
		{"limit with tie", trip.ID, domain.PositionFilter{From: &at, To: &at, Limit: 1}, []domain.Position{inserted[1]}},
		{"from only", trip.ID, domain.PositionFilter{From: &end}, []domain.Position{inserted[3], inserted[0]}},
		{"to only", trip.ID, domain.PositionFilter{To: &at}, []domain.Position{inserted[1], inserted[2]}},
		{"empty", trip.ID, domain.PositionFilter{From: &missing}, []domain.Position{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := listpositions.New(store.repo).ListPositionsFiltered(t.Context(), tc.id, tc.filter)
			if err != nil || got == nil || !slices.Equal(got, tc.want) {
				t.Fatalf("positions=%v,error=%v,want %v", got, err, tc.want)
			}
		})
	}
}
