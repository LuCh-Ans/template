//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=kafka

package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type producerClient interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
	Flush(context.Context) error
	Close()
}
