package kafka

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/mock/gomock"
)

func TestBrokerLagSnapshotUsesAllPartitionsAndRetentionStart(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		t.Run(map[bool]string{false: "existing group", true: "new group"}[unknown], func(t *testing.T) {
			client := NewMockrequestClient(gomock.NewController(t))
			client.EXPECT().Request(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request kmsg.Request) (kmsg.Response, error) {
				switch request := request.(type) {
				case *kmsg.MetadataRequest:
					topic := commandTopic
					return &kmsg.MetadataResponse{Topics: []kmsg.MetadataResponseTopic{{Topic: &topic, Partitions: []kmsg.MetadataResponseTopicPartition{{Partition: 0}, {Partition: 1}, {Partition: 2}}}}}, nil
				case *kmsg.ListOffsetsRequest:
					got := request.Topics[0].Partitions
					if len(got) != 3 {
						t.Error("unread partitions missing", got)
					}
					start := got[0].Timestamp == -2
					var partitions []kmsg.ListOffsetsResponseTopicPartition
					for _, partition := range got {
						offset := int64(10)
						if start {
							offset = 5
						}
						partitions = append(partitions, kmsg.ListOffsetsResponseTopicPartition{Partition: partition.Partition, Offset: offset})
					}
					return &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{{Topic: commandTopic, Partitions: partitions}}}, nil
				case *kmsg.OffsetFetchRequest:
					if request.Group != "test-group" || len(request.Topics[0].Partitions) != 3 {
						t.Error("wrong group request", request)
					}
					if unknown {
						return nil, kerr.GroupIDNotFound
					}
					return &kmsg.OffsetFetchResponse{Topics: []kmsg.OffsetFetchResponseTopic{{Topic: commandTopic, Partitions: []kmsg.OffsetFetchResponseTopicPartition{{Partition: 0, Offset: 7}, {Partition: 1, Offset: -1}, {Partition: 2, Offset: 9}}}}}, nil
				default:
					t.Errorf("unexpected request %T", request)
					return nil, errors.New("unexpected request")
				}
			}).Times(4)
			snapshot, err := (&brokerLagSource{client: client}).Snapshot(t.Context(), "test-group", commandTopic)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(snapshot.Starts, map[int32]int64{0: 5, 1: 5, 2: 5}) || !reflect.DeepEqual(snapshot.Ends, map[int32]int64{0: 10, 1: 10, 2: 10}) {
				t.Fatal(snapshot)
			}
			want := map[int32]int64{0: 7, 2: 9}
			if unknown {
				want = map[int32]int64{}
			}
			if !reflect.DeepEqual(snapshot.Committed, want) {
				t.Fatalf("committed=%v", snapshot.Committed)
			}
		})
	}
}

func TestLagRefreshDoesNotOverwriteNewerLocalCommit(t *testing.T) {
	consumer, _, _ := mockConsumer(t)
	source := NewMocklagSource(gomock.NewController(t))
	consumer.source = source
	consumer.bounds = LagSnapshot{Ends: map[int32]int64{0: 9}}
	consumer.recordCommit(0, 8)
	source.EXPECT().Snapshot(gomock.Any(), gomock.Any(), commandTopic).Return(LagSnapshot{Starts: map[int32]int64{0: 2}, Ends: map[int32]int64{0: 7, 1: 4}, Committed: map[int32]int64{0: 5}}, nil)
	consumer.refreshLag(t.Context())
	if consumer.Lag() != 5 {
		t.Fatalf("lag=%d,want 5", consumer.Lag())
	}
}

func TestLagRefreshKeepsLastSnapshotOnError(t *testing.T) {
	consumer, _, _ := mockConsumer(t)
	source := NewMocklagSource(gomock.NewController(t))
	consumer.source = source
	consumer.bounds = LagSnapshot{Ends: map[int32]int64{0: 5, 1: 6}}
	source.EXPECT().Snapshot(gomock.Any(), gomock.Any(), commandTopic).Return(LagSnapshot{}, errors.New("broker unavailable"))
	consumer.refreshLag(t.Context())
	if consumer.Lag() != 11 {
		t.Fatal("lag incorrectly cleared on outage", consumer.Lag())
	}
}
