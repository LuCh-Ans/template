//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=tripevents_test

package tripevents

import (
	"context"

	"github.com/LuCh-Ans/template/internal/infra/kafka"
)

type messageWriter interface {
	Publish(context.Context, kafka.Message) error
}
