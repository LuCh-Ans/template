//go:generate go tool mockgen -source=grpc_contract.go -destination=grpc_mocks_test.go -package=push

package push

import (
	"context"

	"google.golang.org/grpc"

	pushv1 "github.com/LuCh-Ans/template/internal/generated/push/v1"
)

type pushServiceClient interface {
	SendPush(context.Context, *pushv1.SendPushRequest, ...grpc.CallOption) (*pushv1.SendPushResponse, error)
}
