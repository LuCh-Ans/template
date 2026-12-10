//go:generate go tool mockgen -source=contract_test.go -destination=mocks_test.go -package=trip_test

package trip_test

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	createuc "github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

// One test mock implements the usecase interfaces of the five unary handlers.
type tripUseCases interface {
	CreateTrip(context.Context, createuc.CreateTripInput) (domain.Trip, bool, error)
	GetTrip(context.Context, uuid.UUID) (domain.Trip, error)
	FinishTrip(context.Context, uuid.UUID) (domain.Trip, error)
	SavePosition(context.Context, domain.Position) (domain.Position, error)
	ListPositions(context.Context, uuid.UUID, domain.PositionFilter) ([]domain.Position, error)
}

var _ tripUseCases = (*MocktripUseCases)(nil)
