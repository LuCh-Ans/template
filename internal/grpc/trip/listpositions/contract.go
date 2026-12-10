package listpositions

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type positionUseCase interface {
	ListPositions(context.Context, uuid.UUID, domain.PositionFilter) ([]domain.Position, error)
}
