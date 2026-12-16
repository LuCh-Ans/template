package positions

import (
	"context"
	"fmt"
	"sync"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type tripState struct {
	gate        chan struct{}
	refs        int
	subscribers map[*subscription]struct{}
}

type Hub struct {
	mu       sync.Mutex
	trips    map[uuid.UUID]*tripState
	capacity int
	closed   bool
	active   map[*subscription]struct{}
}

type subscription struct {
	hub     *Hub
	tripID  uuid.UUID
	updates chan domain.Position
	done    chan struct{}
	closed  bool
	aborted bool
	err     error
}

func New(capacity int) (*Hub, error) {
	if capacity < 1 {
		return nil, fmt.Errorf("position subscriber buffer must be positive")
	}
	return &Hub{trips: map[uuid.UUID]*tripState{}, capacity: capacity, active: map[*subscription]struct{}{}}, nil
}

func (h *Hub) state(id uuid.UUID) *tripState {
	state := h.trips[id]
	if state == nil {
		state = &tripState{gate: make(chan struct{}, 1), subscribers: map[*subscription]struct{}{}}
		state.gate <- struct{}{}
		h.trips[id] = state
	}
	return state
}

// Acquire serializes commit + notification for one trip, without a global I/O lock.
func (h *Hub) Acquire(ctx context.Context, id uuid.UUID) (func(), error) {
	h.mu.Lock()
	state := h.state(id)
	state.refs++
	h.mu.Unlock()
	select {
	case <-ctx.Done():
		h.releaseRef(id, state)
		return nil, ctx.Err()
	case <-state.gate:
	}
	var once sync.Once
	release := func() { once.Do(func() { state.gate <- struct{}{}; h.releaseRef(id, state) }) }
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func (h *Hub) releaseRef(id uuid.UUID, state *tripState) {
	h.mu.Lock()
	defer h.mu.Unlock()
	state.refs--
	h.cleanup(id, state)
}

func (h *Hub) cleanup(id uuid.UUID, state *tripState) {
	if state.refs == 0 && len(state.subscribers) == 0 {
		delete(h.trips, id)
	}
}

func (h *Hub) Subscribe(id uuid.UUID) (domain.PositionStream, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, domain.ErrPositionStreamStopped
	}
	sub := &subscription{hub: h, tripID: id, updates: make(chan domain.Position, h.capacity), done: make(chan struct{})}
	h.state(id).subscribers[sub] = struct{}{}
	h.active[sub] = struct{}{}
	return sub, nil
}

func (h *Hub) Publish(position domain.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.trips[position.TripID]
	if state == nil {
		return
	}
	for sub := range state.subscribers {
		select {
		case sub.updates <- position:
		default:
			h.closeSubscription(sub, state, domain.ErrPositionSubscriberSlow)
		}
	}
	h.cleanup(position.TripID, state)
}

func (h *Hub) FinishTrip(id uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.trips[id]
	if state == nil {
		return
	}
	for sub := range state.subscribers {
		h.closeSubscription(sub, state, nil)
	}
	h.cleanup(id, state)
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for sub := range h.active {
		state := h.trips[sub.tripID]
		h.closeSubscription(sub, state, domain.ErrPositionStreamStopped)
		delete(h.active, sub)
		if state != nil {
			h.cleanup(sub.tripID, state)
		}
	}
}

func (h *Hub) closeSubscription(sub *subscription, state *tripState, err error) {
	if !sub.closed {
		sub.closed = true
		if state != nil {
			delete(state.subscribers, sub)
		}
		close(sub.updates)
	}
	if err != nil && !sub.aborted {
		sub.err = err
		sub.aborted = true
		close(sub.done)
	}
}
func (s *subscription) Updates() <-chan domain.Position { return s.updates }
func (s *subscription) Abort() <-chan struct{}          { return s.done }
func (s *subscription) Err() error {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	return s.err
}

func (s *subscription) Close() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	state := s.hub.trips[s.tripID]
	s.hub.closeSubscription(s, state, context.Canceled)
	delete(s.hub.active, s)
	if state != nil {
		s.hub.cleanup(s.tripID, state)
	}
}
