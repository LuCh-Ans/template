//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=create_test

package create

import (
	"context"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

type tripUseCase interface {
	CreateTrip(context.Context, create.CreateTripInput) (domain.Trip, bool, error)
}
