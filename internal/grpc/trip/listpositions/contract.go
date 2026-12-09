//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=listpositions_test

package listpositions

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type positionUseCase interface {
	ListPositionsFiltered(context.Context, uuid.UUID, domain.PositionFilter) ([]domain.Position, error)
}
