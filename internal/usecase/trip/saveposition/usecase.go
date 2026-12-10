package saveposition

import (
	"context"
	"fmt"
	"time"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type UseCase struct {
	tx      txManager
	repo    positionRepository
	tasks   positionTasks
	metrics positionMetrics
	now     func() time.Time
	streams positionStreams
}

func New(tx txManager, repo positionRepository, tasks positionTasks, metrics positionMetrics, streams positionStreams, now func() time.Time) *UseCase {
	return &UseCase{tx: tx, repo: repo, tasks: tasks, metrics: metrics, streams: streams, now: now}
}

func (u *UseCase) SavePosition(ctx context.Context, position domain.Position) (domain.Position, error) {
	if err := position.Validate(u.now()); err != nil {
		return domain.Position{}, fmt.Errorf("validate position: %w", err)
	}

	release, err := u.streams.Acquire(ctx, position.TripID)
	if err != nil {
		return domain.Position{}, fmt.Errorf("acquire trip position stream: %w", err)
	}
	defer release()
	var saved domain.Position
	err = u.tx.Do(ctx, func(ctx context.Context) error {
		if err := u.repo.UpdateLastPosition(ctx, position.TripID, position.RecordedAt); err != nil {
			return err
		}
		var err error
		saved, err = u.repo.InsertPosition(ctx, position)
		return err
	})
	if err != nil {
		return domain.Position{}, fmt.Errorf("save position: %w", err)
	}
	u.streams.Publish(saved)
	// Только после успешного коммита. При откате задача должна остаться в очереди.
	if u.tasks.Cancel(position.TripID) {
		u.metrics.PositionRequestCancelled(ctx)
	}
	u.metrics.PositionSaved(ctx)
	return saved, nil
}
