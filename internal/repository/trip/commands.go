package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

// ClaimCommand reserves the inbox entry before inserting the trip in the same tx.
// The deferred FK is checked at commit; ON CONFLICT serializes concurrent duplicates.
func (r *TripRepository) ClaimCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	tag, err := r.tx.Executor(ctx).Exec(ctx, `INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2) ON CONFLICT (command_id) DO NOTHING`, commandID, tripID)
	if err != nil {
		return false, fmt.Errorf("claim processed command: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (r *TripRepository) GetCommandTrip(ctx context.Context, commandID uuid.UUID) (domain.Trip, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	var tripID uuid.UUID
	if err := r.tx.Executor(ctx).QueryRow(ctx, `SELECT trip_id FROM processed_commands WHERE command_id = $1`, commandID).Scan(&tripID); err != nil {
		return domain.Trip{}, fmt.Errorf("get processed command: %w", err)
	}
	return r.GetByID(ctx, tripID)
}
