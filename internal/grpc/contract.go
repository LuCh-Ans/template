//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=grpcapi_test

package grpcapi

import (
	"context"

	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
)

type tripGetter interface {
	GetTrip(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error)
}
