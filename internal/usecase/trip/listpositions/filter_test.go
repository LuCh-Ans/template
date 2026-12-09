package listpositions_test

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/usecase/trip/listpositions"
)

func TestListPositionsFiltered(t *testing.T) {
	id := uuid.New()
	from := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	failure := errors.New("query failed")
	for _, tc := range []struct {
		name            string
		filter          domain.PositionFilter
		getErr, listErr error
	}{
		{"no filters", domain.PositionFilter{}, nil, nil},
		{"range and limit", domain.PositionFilter{From: &from, To: &to, Limit: 2}, nil, nil},
		{"missing", domain.PositionFilter{}, domain.ErrTripNotFound, nil},
		{"get fails", domain.PositionFilter{}, failure, nil},
		{"list fails", domain.PositionFilter{}, nil, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := NewMockpositionRepository(gomock.NewController(t))
			read := repo.EXPECT().GetByID(t.Context(), id).Return(domain.Trip{ID: id}, tc.getErr)
			positions := []domain.Position{{ID: 2, TripID: id, RecordedAt: from}}
			if tc.getErr == nil {
				repo.EXPECT().ListPositionsFiltered(t.Context(), id, tc.filter).Return(positions, tc.listErr).After(read)
			}
			got, err := listpositions.New(repo).ListPositionsFiltered(t.Context(), id, tc.filter)
			wantErr := tc.getErr
			if wantErr == nil {
				wantErr = tc.listErr
			}
			if !errors.Is(err, wantErr) {
				t.Fatalf("error=%v,want %v", err, wantErr)
			}
			if wantErr == nil && !reflect.DeepEqual(got, positions) {
				t.Fatalf("positions=%v", got)
			}
			if wantErr != nil && got != nil {
				t.Fatalf("error result=%v", got)
			}
		})
	}
}

func TestListPositionsFilteredRejectsInvalidFilterBeforeRepository(t *testing.T) {
	from, to := time.Unix(2, 0), time.Unix(1, 0)
	for _, filter := range []domain.PositionFilter{{Limit: -1}, {From: &from, To: &to}} {
		repo := NewMockpositionRepository(gomock.NewController(t))
		got, err := listpositions.New(repo).ListPositionsFiltered(t.Context(), uuid.New(), filter)
		var validation *domain.ValidationError
		if got != nil || !errors.As(err, &validation) {
			t.Fatalf("positions=%v,error=%v", got, err)
		}
	}
}
