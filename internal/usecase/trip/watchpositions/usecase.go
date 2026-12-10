package watchpositions

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type UseCase struct {
	repo    tripRepository
	streams positionStreams
}

func New(repo tripRepository, streams positionStreams) *UseCase {
	return &UseCase{repo: repo, streams: streams}
}

func (u *UseCase) WatchTripPositions(ctx context.Context, id uuid.UUID) (domain.PositionStream, error) {
	release, err := u.streams.Acquire(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("acquire position subscription: %w", err)
	}
	defer release()
	trip, err := u.repo.GetByID(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("watch trip positions: %w", err)
	}
	if trip.Status == domain.StatusCompleted {
		return nil, domain.ErrTripCompleted
	}
	stream, err := u.streams.Subscribe(id)
	if err != nil {
		return nil, fmt.Errorf("subscribe to trip positions: %w", err)
	}
	return stream, nil
}
func (u *UseCase) Close() { u.streams.Close() }
