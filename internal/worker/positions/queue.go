package positions

import (
	"container/heap"
	"context"
	"fmt"
	"sync"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type EnqueueResult string

const (
	Queued    EnqueueResult = "queued"
	Duplicate EnqueueResult = "duplicate"
	Dropped   EnqueueResult = "dropped"
)

type task struct {
	trip        domain.StaleTrip
	scanContext trace.SpanContext
	started     bool   // защищён Queue.mu, как и pending
	index       int    // позиция в куче; -1 после удаления
	sequence    uint64 // одинаковый возраст сохраняет порядок постановки
}

// Queue выбирает самую старую ожидающую поездку и хранит дедупликацию
// ожидающих и выполняемых задач. Все изменения защищены одним mutex
type Queue struct {
	mu       sync.Mutex
	tasks    taskHeap
	pending  map[uuid.UUID]*task
	capacity int
	sequence uint64
	changed  chan struct{} // смена поколения будит всех ожидающих воркеров
	closed   bool
}

func NewQueue(size int) (*Queue, error) {
	if size <= 0 {
		return nil, fmt.Errorf("position queue size must be positive, got %d", size)
	}
	return &Queue{capacity: size, pending: make(map[uuid.UUID]*task), changed: make(chan struct{})}, nil
}

// TryEnqueue не ждёт свободного места. При заполнении более старая поездка
// вытесняет самую свежую ожидающую. Второй результат — вытесненная поездка:
// сканер учитывает её как dropped и пишет Warn. Выполняемые задачи не вытесняются.
func (q *Queue) TryEnqueue(trip domain.StaleTrip, scanContext trace.SpanContext) (EnqueueResult, *domain.StaleTrip) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return Dropped, nil
	}
	if _, ok := q.pending[trip.ID]; ok {
		return Duplicate, nil
	}
	var evicted *domain.StaleTrip
	if len(q.tasks) == q.capacity {
		latest := 0
		for i := 1; i < len(q.tasks); i++ {
			if q.tasks.Less(latest, i) {
				latest = i
			}
		}
		if !trip.LastActivity.Before(q.tasks[latest].trip.LastActivity) {
			return Dropped, nil
		}
		old := heap.Remove(&q.tasks, latest).(*task)
		delete(q.pending, old.trip.ID)
		evicted = &old.trip
	}
	job := &task{trip: trip, scanContext: scanContext, sequence: q.sequence}
	q.sequence++
	q.pending[trip.ID] = job
	heap.Push(&q.tasks, job)
	q.signal()
	return Queued, evicted
}

// signal вызывается под mu; закрытие канала не теряет уведомления между
// проверкой пустой очереди и началом ожидания, в том числе у нескольких воркеров.
func (q *Queue) signal() {
	close(q.changed)
	q.changed = make(chan struct{})
}

// Len считает только ожидающие задачи; отмена немедленно освобождает место.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.tasks)
}

// Cancel удаляет только ожидающую задачу. Начавшийся Push не прерывается
// и остаётся под дедупликацией до завершения.
func (q *Queue) Cancel(tripID uuid.UUID) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	if job, ok := q.pending[tripID]; ok && !job.started {
		heap.Remove(&q.tasks, job.index)
		delete(q.pending, tripID)
		return true
	}

	return false
}

// Close запрещает постановку и будит воркеров. Уже принятые задачи дорабатываются.
func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		q.signal()
	}
}

func (q *Queue) next(ctx context.Context) (*task, bool) {
	for {
		q.mu.Lock()
		if ctx.Err() != nil {
			q.mu.Unlock()
			return nil, false
		}
		if len(q.tasks) > 0 {
			job := heap.Pop(&q.tasks).(*task)
			job.started = true
			q.mu.Unlock()
			return job, true
		}
		if q.closed {
			q.mu.Unlock()
			return nil, false
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, false
		case <-changed:
		}
	}
}

func (q *Queue) finish(job *task) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.pending[job.trip.ID] == job {
		delete(q.pending, job.trip.ID)
	}
}
