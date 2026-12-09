package trip

import (
	"time"

	"github.com/google/uuid"
)

const TripCompletedEventType = "trip.completed"

// TripCompletedEvent describes the committed transition, without transport types.
type TripCompletedEvent struct {
	EventID    uuid.UUID
	TripID     uuid.UUID
	UserID     uuid.UUID
	DriverID   uuid.UUID
	Price      int64
	StartedAt  time.Time
	FinishedAt time.Time
	OccurredAt time.Time
}
