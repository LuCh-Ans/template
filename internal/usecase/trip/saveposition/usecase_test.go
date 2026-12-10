package saveposition_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/usecase/trip/saveposition"
)

type transactionContextKey struct{}

func TestSavePositionCancelsTaskOnlyAfterCommit(t *testing.T) {
	failure := errors.New("database failure")
	for _, tt := range []struct {
		name      string
		updateErr error
		insertErr error
		commitErr error
		cancelled bool
	}{
		{name: "success", cancelled: true},
		{name: "no waiting task"},
		{name: "update fails", updateErr: failure},
		{name: "insert fails", insertErr: failure},
		{name: "commit fails", commitErr: failure},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, tx, tasks := NewMockpositionRepository(ctrl), NewMocktxManager(ctrl), NewMockpositionTasks(ctrl)
			metrics := NewMockpositionMetrics(ctrl)
			streams := NewMockpositionStreams(ctrl)
			now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
			input := domain.Position{TripID: uuid.New(), RecordedAt: now}
			saved := input
			saved.ID = 42
			streams.EXPECT().Acquire(t.Context(), input.TripID).Return(func() {}, nil)
			txCtx := context.WithValue(t.Context(), transactionContextKey{}, true)
			committed := false
			tx.EXPECT().Do(t.Context(), gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
				if err := fn(txCtx); err != nil {
					return err
				}
				committed = tt.commitErr == nil
				return tt.commitErr
			})
			update := repo.EXPECT().UpdateLastPosition(txCtx, input.TripID, now).Return(tt.updateErr)
			if tt.updateErr == nil {
				repo.EXPECT().InsertPosition(txCtx, input).Return(saved, tt.insertErr).After(update)
			}
			var wantErr error
			if tt.updateErr != nil || tt.insertErr != nil || tt.commitErr != nil {
				wantErr = failure
			} else {
				streams.EXPECT().Publish(saved).Do(func(domain.Position) {
					if !committed {
						t.Fatal("position published before commit")
					}
				})
				tasks.EXPECT().Cancel(input.TripID).DoAndReturn(func(uuid.UUID) bool {
					if !committed {
						t.Fatal("task cancelled before commit")
					}
					return tt.cancelled
				})
				if tt.cancelled {
					metrics.EXPECT().PositionRequestCancelled(t.Context()).Do(func(context.Context) {
						if !committed {
							t.Fatal("cancellation metric before commit")
						}
					})
				}
				metrics.EXPECT().PositionSaved(t.Context()).Do(func(context.Context) {
					if !committed {
						t.Fatal("position metric recorded before commit")
					}
				})
			}
			useCase := saveposition.New(tx, repo, tasks, metrics, streams, func() time.Time { return now })
			got, err := useCase.SavePosition(t.Context(), input)
			if !errors.Is(err, wantErr) {
				t.Fatalf("error=%v, want %v", err, wantErr)
			}
			want := saved
			if wantErr != nil {
				want = domain.Position{}
			}
			if got != want {
				t.Fatalf("position=%+v, want %+v", got, want)
			}
		})
	}
}

func TestSavePositionValidationDoesNotCancelTask(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo, tx, tasks := NewMockpositionRepository(ctrl), NewMocktxManager(ctrl), NewMockpositionTasks(ctrl)
	useCase := saveposition.New(tx, repo, tasks, NewMockpositionMetrics(ctrl), NewMockpositionStreams(ctrl), time.Now)
	if _, err := useCase.SavePosition(t.Context(), domain.Position{}); err == nil {
		t.Fatal("invalid position accepted")
	}
}

func TestRepeatedPositionCountsCancellationOnlyOnce(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo, tx, tasks := NewMockpositionRepository(ctrl), NewMocktxManager(ctrl), NewMockpositionTasks(ctrl)
	metrics := NewMockpositionMetrics(ctrl)
	streams := NewMockpositionStreams(ctrl)
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	input := domain.Position{TripID: uuid.New(), RecordedAt: now}
	streams.EXPECT().Acquire(t.Context(), input.TripID).Return(func() {}, nil).Times(2)
	streams.EXPECT().Publish(input).Times(2)
	tx.EXPECT().Do(t.Context(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }).Times(2)
	repo.EXPECT().UpdateLastPosition(t.Context(), input.TripID, now).Return(nil).Times(2)
	repo.EXPECT().InsertPosition(t.Context(), input).Return(input, nil).Times(2)
	gomock.InOrder(
		tasks.EXPECT().Cancel(input.TripID).Return(true),
		metrics.EXPECT().PositionRequestCancelled(t.Context()),
		metrics.EXPECT().PositionSaved(t.Context()),
		tasks.EXPECT().Cancel(input.TripID).Return(false),
		metrics.EXPECT().PositionSaved(t.Context()),
	)
	usecase := saveposition.New(tx, repo, tasks, metrics, streams, func() time.Time { return now })
	for range 2 {
		if _, err := usecase.SavePosition(t.Context(), input); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSavePositionCancelledWhileWaitingForStreamGate(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMockpositionRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	tasks := NewMockpositionTasks(ctrl)
	metrics := NewMockpositionMetrics(ctrl)
	streams := NewMockpositionStreams(ctrl)
	at := time.Now().UTC()
	position := domain.Position{TripID: uuid.New(), RecordedAt: at}
	streams.EXPECT().Acquire(t.Context(), position.TripID).Return(nil, context.Canceled)
	_, err := saveposition.New(tx, repo, tasks, metrics, streams, func() time.Time { return at }).SavePosition(t.Context(), position)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
