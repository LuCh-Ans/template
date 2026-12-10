package create_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

const claimErrorCase = "claim_error"

const (
	caseNew          = "new"
	caseDuplicate    = "duplicate"
	caseReplayError  = "replay_error"
	caseCreateError  = "create_error"
	caseHistoryError = "history_error"
	caseCommitError  = "commit_error"
)

func TestCreateCommand(t *testing.T) {
	failure := errors.New("database failed")
	for _, name := range []string{caseNew, caseDuplicate, claimErrorCase, caseReplayError, caseCreateError, caseHistoryError, caseCommitError} {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMocktripRepository(ctrl)
			tx := NewMocktxManager(ctrl)
			metrics := NewMocktripMetrics(ctrl)
			var logs bytes.Buffer
			input := validInput()
			commandID := uuid.New()
			input.CommandID = &commandID
			txCtx := context.WithValue(t.Context(), transactionContextKey{}, "command transaction")
			committed := false
			tx.EXPECT().Do(t.Context(), gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
				err := fn(txCtx)
				if err != nil {
					return err
				}
				if name == caseCommitError {
					return failure
				}
				committed = true
				return nil
			})
			var tripID uuid.UUID
			claimed := name != caseDuplicate && name != caseReplayError
			claimErr := error(nil)
			if name == claimErrorCase {
				claimErr = failure
			}
			claim := repo.EXPECT().ClaimCommand(txCtx, commandID, gomock.Any()).DoAndReturn(func(_ context.Context, _, id uuid.UUID) (bool, error) { tripID = id; return claimed, claimErr })
			existing := domain.Trip{ID: uuid.New(), UserID: input.UserID, DriverID: input.DriverID}
			switch name {
			case claimErrorCase:
			case caseDuplicate, caseReplayError:
				var err error
				if name == caseReplayError {
					err = failure
				}
				repo.EXPECT().GetCommandTrip(txCtx, commandID).Return(existing, err).After(claim)
			default:
				var createErr error
				if name == caseCreateError {
					createErr = failure
				}
				insertion := repo.EXPECT().Create(txCtx, gomock.Any()).DoAndReturn(func(_ context.Context, trip domain.Trip) error {
					if trip.ID != tripID {
						t.Fatal("inbox and trip ids differ")
					}
					return createErr
				}).After(claim)
				if createErr == nil {
					var historyErr error
					if name == caseHistoryError {
						historyErr = failure
					}
					repo.EXPECT().AddStatusChange(txCtx, gomock.Any(), nil, domain.StatusActive, "trip created").Return(historyErr).After(insertion)
				}
			}
			if name == caseNew {
				metrics.EXPECT().TripCreated(t.Context()).Do(func(context.Context) {
					if !committed {
						t.Fatal("metric before commit")
					}
				})
			}
			trip, created, err := create.New(slog.New(slog.NewJSONHandler(&logs, nil)), metrics, tx, repo, time.Hour, time.Now).CreateTrip(t.Context(), input)
			wantError := name != caseNew && name != caseDuplicate
			if wantError && !errors.Is(err, failure) || !wantError && err != nil {
				t.Fatalf("error=%v", err)
			}
			if created != (name == caseNew) {
				t.Fatalf("created=%v", created)
			}
			if name == caseDuplicate && trip.ID != existing.ID {
				t.Fatalf("replay=%v", trip)
			}
			if name != caseNew && logs.Len() != 0 {
				t.Fatal("success logged on duplicate or rollback", logs.String())
			}
		})
	}
}
