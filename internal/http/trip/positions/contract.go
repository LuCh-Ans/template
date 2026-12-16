package positions

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=positions_test

type positionSaver interface {
	SavePosition(ctx context.Context, position domain.Position) (domain.Position, error)
}

type positionLister interface {
	ListPositions(ctx context.Context, id uuid.UUID, filter domain.PositionFilter) ([]domain.Position, error)
}
