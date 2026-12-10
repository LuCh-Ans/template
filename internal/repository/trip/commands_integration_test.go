//go:build integration

package trip_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

func commandInput() create.CreateTripInput {
	id := uuid.New()
	return create.CreateTripInput{CommandID: &id, UserID: uuid.New(), DriverID: uuid.New(), Price: 1450}
}

func TestConcurrentCommandCreatesOneTrip(t *testing.T) {
	store := newIntegrationStore(t)
	usecase := create.New(slog.New(slog.NewJSONHandler(io.Discard, nil)), noopTripMetrics{}, store.tx, store.repo, time.Hour, time.Now)
	input := commandInput()
	type outcome struct {
		id      uuid.UUID
		created bool
		err     error
	}
	results := make(chan outcome, 8)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			<-start
			trip, created, err := usecase.CreateTrip(t.Context(), input)
			results <- outcome{trip.ID, created, err}
		})
	}
	close(start)
	wg.Wait()
	close(results)
	var id uuid.UUID
	created := 0
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if id == uuid.Nil {
			id = result.id
		}
		if result.id != id {
			t.Fatal("duplicate created another trip")
		}
		if result.created {
			created++
		}
	}
	if created != 1 {
		t.Fatal("created", created)
	}
	for _, table := range []string{"trips", "processed_commands", "trip_status_history"} {
		var count int
		if err := store.pool.QueryRow(t.Context(), "SELECT count(*) FROM "+table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Fatalf("%s rows=%d", table, count)
		}
	}
}

func TestCommandRollbackReleasesInboxEntry(t *testing.T) {
	store := newIntegrationStore(t)
	usecase := create.New(slog.New(slog.NewJSONHandler(io.Discard, nil)), noopTripMetrics{}, store.tx, store.repo, time.Hour, time.Now)
	input := commandInput()
	failure := errors.New("rollback after inserting trip")
	err := store.tx.Do(t.Context(), func(ctx context.Context) error {
		if _, _, err := usecase.CreateTrip(ctx, input); err != nil {
			return err
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	var count int
	if err := store.pool.QueryRow(t.Context(), `SELECT count(*) FROM processed_commands WHERE command_id=$1`, input.CommandID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("inbox survived rollback")
	}
	trip, created, err := usecase.CreateTrip(t.Context(), input)
	if err != nil || !created || trip.ID == uuid.Nil {
		t.Fatalf("retry after rollback: %v,%v,%v", trip, created, err)
	}
}

func TestDeferredInboxForeignKeyPreventsOrphans(t *testing.T) {
	store := newIntegrationStore(t)
	id := uuid.New()
	err := store.tx.Do(t.Context(), func(ctx context.Context) error { _, err := store.repo.ClaimCommand(ctx, id, uuid.New()); return err })
	if err == nil {
		t.Fatal("committed an inbox entry without its trip")
	}
	var count int
	if err := store.pool.QueryRow(t.Context(), `SELECT count(*) FROM processed_commands WHERE command_id=$1`, id).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("orphaned inbox entry")
	}
}
