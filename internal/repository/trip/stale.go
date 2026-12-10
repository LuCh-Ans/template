package trip

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

// Предикат status совпадает с условием частичного индекса.
const listStaleTripsSQL = `
	SELECT id, driver_id, COALESCE(last_position_at, started_at) AS last_activity
	FROM trips
	WHERE status = 'active'
	  AND COALESCE(last_position_at, started_at) < now() - $1::interval
`

const firstStaleBatchSQL = listStaleTripsSQL + `
	ORDER BY last_activity ASC, id ASC
	LIMIT $2`

const nextStaleBatchSQL = listStaleTripsSQL + `
	  AND (COALESCE(last_position_at, started_at), id) > ($2::timestamptz, $3::uuid)
	ORDER BY last_activity ASC, id ASC
	LIMIT $4`

func (r *TripRepository) ListStaleTrips(ctx context.Context, staleAfter time.Duration, limit int, after *domain.StaleTripCursor) ([]domain.StaleTrip, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("stale trips batch size must be positive, got %d", limit)
	}
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	age := pgtype.Interval{Microseconds: staleAfter.Microseconds(), Valid: true}
	query := firstStaleBatchSQL
	args := []any{age, limit}
	if after != nil {
		query = nextStaleBatchSQL
		args = []any{age, after.LastActivity, after.ID, limit}
	}
	rows, err := r.tx.Executor(ctx).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query stale trips: %w", err)
	}
	defer rows.Close()

	var trips []domain.StaleTrip
	for rows.Next() {
		var trip domain.StaleTrip
		if err := rows.Scan(&trip.ID, &trip.DriverID, &trip.LastActivity); err != nil {
			return nil, fmt.Errorf("scan stale trip: %w", err)
		}
		trip.LastActivity = trip.LastActivity.UTC()
		trips = append(trips, trip)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read stale trips: %w", err)
	}
	return trips, nil
}
