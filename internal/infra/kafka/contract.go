//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=kafka

package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type producerClient interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
	Flush(context.Context) error
	Close()
}

type (
	commandHandler interface {
		Handle(context.Context, Record) error
	}
	consumerClient interface {
		LeaveGroupContext(context.Context) error
		PollRecords(context.Context, int) kgo.Fetches
		CommitRecords(context.Context, ...*kgo.Record) error
		SetOffsets(map[string]map[int32]kgo.EpochOffset)
		AllowRebalance()
		PauseFetchPartitions(map[string][]int32) map[string][]int32
		ResumeFetchPartitions(map[string][]int32)
		Request(context.Context, kmsg.Request) (kmsg.Response, error)
		Close()
	}
)

// Separate interface keeps broker I/O out of consumer scheduling tests.
type (
	lagSource interface {
		Snapshot(context.Context, string, string) (LagSnapshot, error)
	}
	requestClient interface {
		Request(context.Context, kmsg.Request) (kmsg.Response, error)
	}
)
