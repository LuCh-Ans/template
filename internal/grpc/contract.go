//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=grpcapi_test

package grpcapi

import (
	"context"

	"google.golang.org/grpc"

	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
)

type tripGetter interface {
	GetTrip(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error)
}

type tripCreator interface {
	CreateTrip(context.Context, *tripv1.CreateTripRequest) (*tripv1.Trip, error)
}
type tripFinisher interface {
	FinishTrip(context.Context, *tripv1.FinishTripRequest) (*tripv1.Trip, error)
}
type positionAdder interface {
	AddPosition(context.Context, *tripv1.AddPositionRequest) (*tripv1.Position, error)
}
type positionLister interface {
	ListPositions(context.Context, *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error)
}

type positionWatcher interface {
	WatchTripPositions(*tripv1.WatchTripPositionsRequest, grpc.ServerStreamingServer[tripv1.Position]) error
	Close()
}
