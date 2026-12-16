package container

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/LuCh-Ans/template/internal/config"
	"github.com/LuCh-Ans/template/internal/gateway/push"
)

type positionPushClient interface {
	RequestPosition(context.Context, uuid.UUID, uuid.UUID, string) error
	Close()
}

func newPushClient(cfg config.PushConfig) (positionPushClient, error) {
	switch cfg.Transport {
	case "", config.PushTransportGRPC:
		return push.NewGRPC(cfg.GRPCAddr, cfg.RequestTimeout)
	case config.PushTransportHTTP:
		return push.New(cfg.HTTPURL, cfg.RequestTimeout)
	default:
		return nil, fmt.Errorf("unsupported push transport %q", cfg.Transport)
	}
}
