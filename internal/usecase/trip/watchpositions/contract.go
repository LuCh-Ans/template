//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=watchpositions_test

package watchpositions

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

type (
	tripRepository interface {
		GetByID(context.Context, uuid.UUID) (domain.Trip, error)
	}
	positionStreams interface {
		Acquire(context.Context, uuid.UUID) (func(), error)
		Subscribe(uuid.UUID) (domain.PositionStream, error)
		Close()
	}
)
