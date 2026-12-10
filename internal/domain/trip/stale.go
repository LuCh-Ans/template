package trip

import (
	"time"

	"github.com/google/uuid"
)

type StaleTrip struct {
	ID           uuid.UUID
	DriverID     uuid.UUID
	LastActivity time.Time
}

// StaleTripCursor — последний прочитанный ключ сортировки, без OFFSET.
type StaleTripCursor struct {
	LastActivity time.Time
	ID           uuid.UUID
}
