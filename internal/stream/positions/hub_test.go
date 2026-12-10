package positions

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/google/uuid"
	"go.uber.org/goleak"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }
func testHub(t *testing.T, capacity int) *Hub {
	t.Helper()
	hub, err := New(capacity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(hub.Close)
	return hub
}

func subscribe(t *testing.T, h *Hub, id uuid.UUID) domain.PositionStream {
	t.Helper()
	sub, err := h.Subscribe(id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	return sub
}

func TestHubFanoutSlowSubscriberAndFinish(t *testing.T) {
	h := testHub(t, 1)
	id := uuid.New()
	slow, fast := subscribe(t, h, id), subscribe(t, h, id)
	other := subscribe(t, h, uuid.New())
	first := domain.Position{ID: 1, TripID: id}
	second := domain.Position{ID: 2, TripID: id}
	h.Publish(first)
	if got := <-fast.Updates(); got != first {
		t.Fatal(got)
	}
	h.Publish(second)
	if got := <-fast.Updates(); got != second {
		t.Fatal(got)
	}
	<-slow.Abort()
	if !errors.Is(slow.Err(), domain.ErrPositionSubscriberSlow) {
		t.Fatal(slow.Err())
	}
	select {
	case <-other.Updates():
		t.Fatal("other trip received update")
	default:
	}
	h.FinishTrip(id)
	if fast.Err() != nil {
		t.Fatal(fast.Err())
	}
	if _, open := <-fast.Updates(); open {
		t.Fatal("updates left open")
	}
	other.Close()
	if len(h.trips) != 0 {
		t.Fatal("empty trips retained", len(h.trips))
	}
}

func TestFinishDrainsBufferedUpdatesAndShutdownAborts(t *testing.T) {
	h := testHub(t, 2)
	id := uuid.New()
	sub := subscribe(t, h, id)
	h.Publish(domain.Position{ID: 1, TripID: id})
	h.FinishTrip(id)
	if got := <-sub.Updates(); got.ID != 1 {
		t.Fatal("committed update lost on finish")
	}
	if _, open := <-sub.Updates(); open || sub.Err() != nil {
		t.Fatal("finish not clean")
	}
	next := subscribe(t, h, uuid.New())
	h.Close()
	<-next.Abort()
	if !errors.Is(next.Err(), domain.ErrPositionStreamStopped) {
		t.Fatal(next.Err())
	}
	if _, err := h.Subscribe(uuid.New()); !errors.Is(err, domain.ErrPositionStreamStopped) {
		t.Fatal(err)
	}
}

func TestAcquireCancellationSerializesSameTripOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := testHub(t, 1)
		id := uuid.New()
		release, err := h.Acquire(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() {
			unlock, err := h.Acquire(ctx, id)
			if err == nil {
				unlock()
			}
			result <- err
		}()
		synctest.Wait()
		unlock, err := h.Acquire(t.Context(), uuid.New())
		if err != nil {
			t.Fatal(err)
		}
		unlock()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		release()
		release()
		if len(h.trips) != 0 {
			t.Fatal("gate retained after cancellation")
		}
	})
}

func TestHubDoesNotRetainCompletedTripTombstones(t *testing.T) {
	h := testHub(t, 1)
	for range 1000 {
		id := uuid.New()
		sub := subscribe(t, h, id)
		release, err := h.Acquire(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		h.FinishTrip(id)
		release()
		sub.Close()
	}
	if len(h.trips) != 0 {
		t.Fatal("trip states leaked", len(h.trips))
	}
	if _, err := New(0); err == nil {
		t.Fatal("zero capacity accepted")
	}
}

func TestCommittedPointPrecedesConcurrentFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := testHub(t, 2)
		id := uuid.New()
		sub := subscribe(t, h, id)
		release, err := h.Acquire(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			unlock, err := h.Acquire(t.Context(), id)
			if err != nil {
				t.Error(err)
				return
			}
			defer unlock()
			h.FinishTrip(id)
			close(done)
		}()
		synctest.Wait()
		h.Publish(domain.Position{ID: 42, TripID: id})
		release()
		<-done
		if got := <-sub.Updates(); got.ID != 42 {
			t.Fatal("finish overtook committed point")
		}
		if _, open := <-sub.Updates(); open {
			t.Fatal("stream did not finish")
		}
	})
}

func TestShutdownAbortsFinishedButNotYetDrainedSubscription(t *testing.T) {
	h := testHub(t, 2)
	id := uuid.New()
	sub := subscribe(t, h, id)
	h.Publish(domain.Position{TripID: id})
	h.FinishTrip(id)
	h.Close()
	<-sub.Abort()
	if !errors.Is(sub.Err(), domain.ErrPositionStreamStopped) {
		t.Fatal("finished subscription could block shutdown", sub.Err())
	}
	if len(h.active) != 0 || len(h.trips) != 0 {
		t.Fatal("stream state retained after shutdown")
	}
}
