package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type TripMetrics struct {
	created          metric.Int64Counter
	completed        metric.Int64Counter
	positions        metric.Int64Counter
	positionRequests metric.Int64Counter
	registration     metric.Registration
}

func NewTripMetrics(repo activeTripCounter) (*TripMetrics, error) {
	meter := otel.Meter("trip-service/trips")

	created, err := meter.Int64Counter(
		"tripgo.trips.created",
		metric.WithUnit("{trip}"),
		metric.WithDescription("Number of successfully created trips"),
	)
	if err != nil {
		return nil, fmt.Errorf("create trips created counter: %w", err)
	}

	completed, err := meter.Int64Counter(
		"tripgo.trips.completed",
		metric.WithUnit("{trip}"),
		metric.WithDescription("Number of successfully completed trips"),
	)
	if err != nil {
		return nil, fmt.Errorf("create trips completed counter: %w", err)
	}

	positions, err := meter.Int64Counter("tripgo.positions.saved", metric.WithUnit("{position}"))
	if err != nil {
		return nil, fmt.Errorf("create positions saved counter: %w", err)
	}
	positionRequests, err := otel.Meter("trip-service/positions").Int64Counter("tripgo.position_requests", metric.WithUnit("{request}"))
	if err != nil {
		return nil, fmt.Errorf("create position requests counter: %w", err)
	}
	active, err := meter.Int64ObservableGauge(
		"tripgo.trips.active",
		metric.WithUnit("{trip}"),
		metric.WithDescription("Number of currently active trips"),
	)
	if err != nil {
		return nil, fmt.Errorf("create active trips gauge: %w", err)
	}

	registration, err := meter.RegisterCallback(
		func(ctx context.Context, observer metric.Observer) error {
			count, err := repo.CountActive(ctx)
			if err != nil {
				// Не выдаём ошибку БД за отсутствие активных поездок
				return fmt.Errorf("observe active trips: %w", err)
			}

			observer.ObserveInt64(active, count)
			return nil
		},
		active,
	)
	if err != nil {
		return nil, fmt.Errorf("register active trips callback: %w", err)
	}

	return &TripMetrics{
		created:          created,
		completed:        completed,
		positions:        positions,
		positionRequests: positionRequests,
		registration:     registration,
	}, nil
}

func (m *TripMetrics) TripCreated(ctx context.Context) {
	m.created.Add(ctx, 1)
}

func (m *TripMetrics) TripCompleted(ctx context.Context) {
	m.completed.Add(ctx, 1)
}

func (m *TripMetrics) PositionSaved(ctx context.Context) { m.positions.Add(ctx, 1) }

func (m *TripMetrics) Close() error {
	return m.registration.Unregister()
}

// PositionRequestCancelled учитывает только успешно удалённую ожидающую задачу.
// Длительность не пишем: внешнего вызова Push не было.
func (m *TripMetrics) PositionRequestCancelled(ctx context.Context) {
	m.positionRequests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "cancelled")))
}
