//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=addposition_test

package addposition

import (
	"context"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type positionUseCase interface {
	SavePosition(context.Context, domain.Position) (domain.Position, error)
}
