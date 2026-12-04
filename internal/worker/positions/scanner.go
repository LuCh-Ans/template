package positions

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type Scanner struct {
	repo       staleTripRepository
	queue      *Queue
	staleAfter time.Duration
	batchSize  int
	logger     *slog.Logger
	tracer     trace.Tracer
	checks     metric.Int64Counter
	requests   metric.Int64Counter
	rowsRead   metric.Int64Histogram
}

func NewScanner(repo staleTripRepository, queue *Queue, staleAfter time.Duration, batchSize int, logger *slog.Logger) (*Scanner, error) {
	if staleAfter <= 0 {
		return nil, fmt.Errorf("position stale interval must be positive, got %s", staleAfter)
	}
	if batchSize <= 0 {
		return nil, fmt.Errorf("position scan batch size must be positive, got %d", batchSize)
	}
	meter := otel.Meter("trip-service/positions")
	checks, err := meter.Int64Counter("tripgo.stale_checks", metric.WithUnit("{check}"))
	if err != nil {
		return nil, fmt.Errorf("create stale checks counter: %w", err)
	}
	requests, err := meter.Int64Counter("tripgo.position_requests", metric.WithUnit("{request}"))
	if err != nil {
		return nil, fmt.Errorf("create position requests counter: %w", err)
	}
	rowsRead, err := meter.Int64Histogram("tripgo.stale_checks.rows_read", metric.WithUnit("{trip}"))
	if err != nil {
		return nil, fmt.Errorf("create stale checks rows read histogram: %w", err)
	}
	return &Scanner{
		repo: repo, queue: queue, staleAfter: staleAfter, batchSize: batchSize, logger: logger,
		tracer: otel.Tracer("trip-service/positions"), checks: checks, requests: requests, rowsRead: rowsRead,
	}, nil
}

// Run вызывается один раз в одной фоновой горутине с контекстом жизни сканера.
// Запрос и постановка синхронны: обходы не накладываются. Первый обход — по тику.
// Репозиторий ограничивает запрос своим DATABASE_QUERY_TIMEOUT.
// Run владеет тикером и закрывает очередь при выходе, оставляя буфер читателям.
func (s *Scanner) Run(ctx context.Context, ticker Ticker) {
	s.logger.InfoContext(ctx, "position scanner started")
	defer s.logger.InfoContext(ctx, "position scanner stopped")
	defer ticker.Stop()
	defer s.queue.Close()
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ticker.C():
			if !ok || ctx.Err() != nil {
				return
			}
			s.scan(ctx)
		}
	}
}

func (s *Scanner) scan(ctx context.Context) {
	ctx, span := s.tracer.Start(ctx, "positions.scan")
	defer span.End()
	var rowsRead int64
	defer func() { s.rowsRead.Record(ctx, rowsRead) }()
	var after *domain.StaleTripCursor // Каждый тик начинается с первой порции.
	for {
		if ctx.Err() != nil {
			return
		}
		trips, err := s.repo.ListStaleTrips(ctx, s.staleAfter, s.batchSize, after)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "list stale trips")
			if ctx.Err() == nil {
				s.logger.ErrorContext(ctx, "list stale trips failed", "error", err)
			}
			return
		}
		rowsRead += int64(len(trips))
		if !s.enqueueBatch(ctx, trips, span.SpanContext()) || len(trips) < s.batchSize {
			return
		}
		last := trips[len(trips)-1]
		after = &domain.StaleTripCursor{LastActivity: last.LastActivity, ID: last.ID}
	}
}

func (s *Scanner) enqueueBatch(ctx context.Context, trips []domain.StaleTrip, scan trace.SpanContext) bool {
	for _, trip := range trips {
		if ctx.Err() != nil {
			return false
		}
		result, evicted := s.queue.TryEnqueue(trip, scan)
		attrs := metric.WithAttributes(attribute.String("result", string(result)))
		s.checks.Add(ctx, 1, attrs)
		if result == Dropped {
			s.recordDrop(ctx, trip)
			return false
		}
		if evicted != nil {
			s.checks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", string(Dropped))))
			s.recordDrop(ctx, *evicted)
			return false // Первый dropped, включая вытеснение, завершает тик.
		}
	}
	return true
}

func (s *Scanner) recordDrop(ctx context.Context, trip domain.StaleTrip) {
	s.requests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", string(Dropped))))
	s.logger.WarnContext(ctx, "position request queue full", "trip_id", trip.ID)
}
