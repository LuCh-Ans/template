package watchpositions_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/usecase/trip/watchpositions"
)

func TestWatchTripPositions(t *testing.T) {
	failure := errors.New("database unavailable")
	for _, tc := range []struct {
		name                        string
		status                      domain.TripStatus
		readErr, subscribeErr, want error
	}{
		{name: "active", status: domain.StatusActive},
		{name: "completed", status: domain.StatusCompleted, want: domain.ErrTripCompleted},
		{name: "missing", readErr: domain.ErrTripNotFound, want: domain.ErrTripNotFound},
		{name: "read error", readErr: failure, want: failure},
		{name: "shutdown", status: domain.StatusActive, subscribeErr: domain.ErrPositionStreamStopped, want: domain.ErrPositionStreamStopped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMocktripRepository(ctrl)
			streams := NewMockpositionStreams(ctrl)
			id := uuid.New()
			released := false
			acquired := streams.EXPECT().Acquire(t.Context(), id).Return(func() { released = true }, nil)
			read := repo.EXPECT().GetByID(t.Context(), id).Return(domain.Trip{ID: id, Status: tc.status}, tc.readErr).After(acquired)
			if tc.readErr == nil && tc.status == domain.StatusActive {
				streams.EXPECT().Subscribe(id).Return(nil, tc.subscribeErr).After(read)
			}
			_, err := watchpositions.New(repo, streams).WatchTripPositions(t.Context(), id)
			if !errors.Is(err, tc.want) || !released {
				t.Fatalf("error=%v,released=%v", err, released)
			}
		})
	}
}

func TestWatchCancelledBeforeAcquire(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	streams := NewMockpositionStreams(ctrl)
	id := uuid.New()
	streams.EXPECT().Acquire(t.Context(), id).Return(nil, context.Canceled)
	_, err := watchpositions.New(repo, streams).WatchTripPositions(t.Context(), id)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	streams.EXPECT().Close()
	watchpositions.New(repo, streams).Close()
}
