//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=tripcommands

package tripcommands

import (
	"context"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/infra/kafka"
	"github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

type (
	tripCreator interface {
		CreateTrip(context.Context, create.CreateTripInput) (domain.Trip, bool, error)
	}
	messageWriter interface {
		Publish(context.Context, kafka.Message) error
	}
)
