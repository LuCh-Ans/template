package finish_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/usecase/trip/finish"
)

type transactionContextKey struct{}

func TestFinishTrip(t *testing.T) {
	failure := errors.New("database failure")
	tests := []struct {
		name       string
		status     domain.TripStatus
		readErr    error
		updateErr  error
		historyErr error
		txErr      error
		commitErr  error
		publishErr error
		updated    bool
		wantErr    error
	}{
		{name: "success", status: domain.StatusActive, updated: true},
		{name: "publish fails after commit", status: domain.StatusActive, updated: true, publishErr: failure},
		{name: "already completed", status: domain.StatusCompleted, wantErr: domain.ErrTripCompleted},
		{name: "missing", readErr: domain.ErrTripNotFound, wantErr: domain.ErrTripNotFound},
		{name: "read failure", readErr: failure, wantErr: failure},
		{name: "update failure", status: domain.StatusActive, updateErr: failure, wantErr: failure},
		{name: "concurrent finish", status: domain.StatusActive, wantErr: domain.ErrTripCompleted},
		{name: "history failure", status: domain.StatusActive, updated: true, historyErr: failure, wantErr: failure},
		{name: "transaction failure", txErr: failure, wantErr: failure},
		{name: "commit failure", commitErr: failure, wantErr: failure, status: domain.StatusActive, updated: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			ctrl := gomock.NewController(t)
			metrics := NewMocktripMetrics(ctrl)
			events := NewMockcompletedEventPublisher(ctrl)
			streams := NewMockpositionStreams(ctrl)
			repo := NewMocktripRepository(ctrl)
			tx := NewMocktxManager(ctrl)
			ctx := t.Context()
			committed := false
			var publishedEventID uuid.UUID
			txCtx := context.WithValue(ctx, transactionContextKey{}, "transaction")
			now := time.Date(2026, 11, 6, 12, 0, 0, 123456789, time.FixedZone("local", 3*3600))
			at := now.UTC().Truncate(time.Microsecond)
			id := uuid.New()
			streams.EXPECT().Acquire(ctx, id).Return(func() {}, nil)
			userID, driverID := uuid.New(), uuid.New()
			current := domain.Trip{ID: id, UserID: userID, DriverID: driverID, Price: 1450, StartedAt: at.Add(-time.Hour), Status: tt.status}
			completed := current
			completed.Status = domain.StatusCompleted
			completed.FinishedAt = &at
			if tt.txErr != nil {
				tx.EXPECT().Do(ctx, gomock.Any()).Return(tt.txErr)
			} else {
				tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
					if err := fn(txCtx); err != nil {
						return err
					}
					if logs.Len() != 0 {
						t.Fatal("success logged before transaction committed")
					}
					committed = tt.commitErr == nil
					return tt.commitErr
				})
				read := repo.EXPECT().GetByID(txCtx, id).Return(current, tt.readErr)
				if tt.readErr == nil && tt.status == domain.StatusActive {
					update := repo.EXPECT().FinishActive(txCtx, id, at).Return(completed, tt.updated, tt.updateErr).After(read)
					if tt.updateErr == nil && tt.updated {
						from := domain.StatusActive
						repo.EXPECT().AddStatusChange(txCtx, id, &from, domain.StatusCompleted, "finished by driver").
							Return(tt.historyErr).After(update)
					}
				}
			}
			if tt.wantErr == nil {
				streams.EXPECT().FinishTrip(id).Do(func(uuid.UUID) {
					if !committed {
						t.Fatal("stream closed before commit")
					}
				})
				events.EXPECT().PublishTripCompleted(ctx, gomock.Any()).DoAndReturn(func(gotCtx context.Context, event domain.TripCompletedEvent) error {
					if !committed || gotCtx != ctx {
						t.Fatal("publication before commit or with transaction context")
					}
					if event.EventID == uuid.Nil || event.TripID != id || event.UserID != userID || event.DriverID != driverID || event.Price != completed.Price || !event.StartedAt.Equal(completed.StartedAt) || !event.FinishedAt.Equal(at) || !event.OccurredAt.Equal(at) {
						t.Fatalf("event=%+v", event)
					}
					publishedEventID = event.EventID
					return tt.publishErr
				})
				metrics.EXPECT().TripCompleted(ctx).Do(func(context.Context) {
					if !committed {
						t.Fatal("metric recorded before commit")
					}
				})
			}
			got, err := finish.New(slog.New(slog.NewJSONHandler(&logs, nil)), metrics, tx, repo, events, streams, func() time.Time { return now }).FinishTrip(ctx, id)
			assertFinishLogs(t, logs.String(), got, publishedEventID, tt.wantErr, tt.publishErr)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			want := completed
			if tt.wantErr != nil {
				want = domain.Trip{}
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("trip = %#v, want %#v", got, want)
			}
		})
	}
}

func assertFinishLogs(t *testing.T, logs string, trip domain.Trip, publishedEventID uuid.UUID, operationErr, publishErr error) {
	t.Helper()
	if operationErr != nil {
		if logs != "" {
			t.Fatalf("logs on rollback: %s", logs)
		}
		return
	}
	lines := strings.Split(strings.TrimSpace(logs), "\n")
	want := 1
	if publishErr != nil {
		want = 2
	}
	if len(lines) != want {
		t.Fatalf("log count=%d,want %d: %s", len(lines), want, logs)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatal(err)
	}
	if record["msg"] != "trip completed" || record["trip_id"] != trip.ID.String() {
		t.Fatalf("success log=%v", record)
	}
	if publishErr == nil {
		return
	}
	if err := json.Unmarshal([]byte(lines[1]), &record); err != nil {
		t.Fatal(err)
	}
	if record["level"] != "ERROR" || record["msg"] != "publish trip completed failed" || record["error"] != publishErr.Error() || record["trip_id"] != trip.ID.String() || record["event_type"] != domain.TripCompletedEventType {
		t.Fatalf("publish log=%v", record)
	}
	eventID, _ := record["event_id"].(string)
	if eventID != publishedEventID.String() {
		t.Fatalf("event id missing: %v", record)
	}
}

func TestFinishCancelledWhileWaitingForStreamGate(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	metrics := NewMocktripMetrics(ctrl)
	events := NewMockcompletedEventPublisher(ctrl)
	streams := NewMockpositionStreams(ctrl)
	id := uuid.New()
	streams.EXPECT().Acquire(t.Context(), id).Return(nil, context.Canceled)
	_, err := finish.New(slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)), metrics, tx, repo, events, streams, time.Now).FinishTrip(t.Context(), id)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
