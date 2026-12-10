//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=watchpositions_test

package watchpositions

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
)

type watchUseCase interface {
	WatchTripPositions(context.Context, uuid.UUID) (domain.PositionStream, error)
	Close()
}

// serverStream mirrors the transport boundary for generated gomock tests.
type serverStream interface {
	Send(*tripv1.Position) error
	SetHeader(metadata.MD) error
	SendHeader(metadata.MD) error
	SetTrailer(metadata.MD)
	Context() context.Context
	SendMsg(any) error
	RecvMsg(any) error
}
