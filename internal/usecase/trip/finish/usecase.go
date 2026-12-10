package finish

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type UseCase struct {
	logger  *slog.Logger
	metrics tripMetrics
	tx      txManager
	repo    tripRepository
	events  completedEventPublisher
	now     func() time.Time
	streams positionStreams
}

func New(
	logger *slog.Logger,
	metrics tripMetrics,
	tx txManager,
	repo tripRepository,
	events completedEventPublisher,
	streams positionStreams,
	now func() time.Time,
) *UseCase {
	return &UseCase{
		logger:  logger,
		metrics: metrics,
		tx:      tx,
		repo:    repo,
		events:  events,
		streams: streams,
		now:     now,
	}
}

func (u *UseCase) FinishTrip(ctx context.Context, id uuid.UUID) (domain.Trip, error) {
	release, err := u.streams.Acquire(ctx, id)
	if err != nil {
		return domain.Trip{}, fmt.Errorf("acquire trip position stream: %w", err)
	}
	defer release()
	var finished domain.Trip

	err = u.tx.Do(ctx, func(ctx context.Context) error {
		current, err := u.repo.GetByID(ctx, id)
		if err != nil {
			return err
		}

		at := u.now().UTC().Truncate(time.Microsecond)
		if err := current.Finish(at); err != nil {
			return err
		}

		trip, updated, err := u.repo.FinishActive(ctx, id, at)
		if err != nil {
			return err
		}
		if !updated {
			return domain.ErrTripCompleted
		}

		from := domain.StatusActive
		if err := u.repo.AddStatusChange(
			ctx, id, &from, domain.StatusCompleted, "finished by driver",
		); err != nil {
			return err
		}

		finished = trip
		return nil
	})
	if err != nil {
		return domain.Trip{}, fmt.Errorf("finish trip: %w", err)
	}
	u.streams.FinishTrip(id)
	release()
	u.metrics.TripCompleted(ctx)
	u.logger.InfoContext(ctx, "trip completed", "trip_id", finished.ID.String())
	event := domain.TripCompletedEvent{
		EventID: uuid.New(), TripID: finished.ID, UserID: finished.UserID, DriverID: finished.DriverID,
		Price: finished.Price, StartedAt: finished.StartedAt,
		OccurredAt: u.now().UTC().Truncate(time.Microsecond),
	}
	if finished.FinishedAt != nil {
		event.FinishedAt = *finished.FinishedAt
	}
	// The database commit is final. Publication failure must not turn success into 500.
	if err := u.events.PublishTripCompleted(ctx, event); err != nil {
		u.logger.ErrorContext(ctx, "publish trip completed failed", "trip_id", event.TripID.String(), "event_id", event.EventID.String(), "event_type", domain.TripCompletedEventType, "error", err)
	}
	return finished, nil
}
