//go:build integration

package kafkatest

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/LuCh-Ans/template/internal/config"
)

func Config(t *testing.T) config.KafkaConfig {
	t.Helper()
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Fatal("BROKER_BROKERS is required; start the lab 4 environment")
	}
	result := config.KafkaConfig{EventsTopic: os.Getenv("TRIP_EVENTS_TOPIC"), PublishTimeout: 2 * time.Second}
	if result.EventsTopic == "" {
		result.EventsTopic = config.DefaultTripEventsTopic
	}
	for _, broker := range strings.Split(brokers, ",") {
		result.Brokers = append(result.Brokers, strings.TrimSpace(broker))
	}
	if err := result.Validate(); err != nil {
		t.Fatal(err)
	}
	return result
}

// Reader snapshots end offsets before publication and never joins a consumer group.
func Reader(t *testing.T, cfg config.KafkaConfig) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	metadata := kmsg.NewPtrMetadataRequest()
	metadata.Topics = []kmsg.MetadataRequestTopic{{Topic: &cfg.EventsTopic}}
	response, err := client.Request(ctx, metadata)
	if err != nil {
		t.Fatal(err)
	}
	lookup := kmsg.NewPtrListOffsetsRequest()
	for _, topic := range response.(*kmsg.MetadataResponse).Topics {
		if topic.ErrorCode != 0 {
			t.Fatal(kerr.ErrorForCode(topic.ErrorCode))
		}
		requestTopic := kmsg.ListOffsetsRequestTopic{Topic: cfg.EventsTopic}
		for _, partition := range topic.Partitions {
			requestPartition := kmsg.NewListOffsetsRequestTopicPartition()
			requestPartition.Partition, requestPartition.Timestamp = partition.Partition, -1
			requestTopic.Partitions = append(requestTopic.Partitions, requestPartition)
		}
		lookup.Topics = append(lookup.Topics, requestTopic)
	}
	response, err = client.Request(ctx, lookup)
	if err != nil {
		t.Fatal(err)
	}
	partitions := map[int32]kgo.Offset{}
	for _, topic := range response.(*kmsg.ListOffsetsResponse).Topics {
		for _, partition := range topic.Partitions {
			if partition.ErrorCode != 0 {
				t.Fatal(kerr.ErrorForCode(partition.ErrorCode))
			}
			partitions[partition.Partition] = kgo.NewOffset().At(partition.Offset)
		}
	}
	if len(partitions) == 0 {
		t.Fatal("events topic has no partitions")
	}
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{cfg.EventsTopic: partitions})
	return client
}

func Read(t *testing.T, client *kgo.Client, keys ...string) map[string]*kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	wanted := map[string]bool{}
	for _, key := range keys {
		wanted[key] = true
	}
	found := map[string]*kgo.Record{}
	for len(found) < len(wanted) {
		fetches := client.PollFetches(ctx)
		if errors := fetches.Errors(); len(errors) != 0 {
			t.Fatal(fmt.Sprint(errors))
		}
		fetches.EachRecord(func(record *kgo.Record) {
			key := string(record.Key)
			if !wanted[key] {
				return
			}
			if _, duplicate := found[key]; duplicate {
				t.Errorf("duplicate event for test trip %s", key)
			}
			found[key] = record
		})
	}
	return found
}

// ConsumerConfig isolates both topics and the consumer group from the running app.
func ConsumerConfig(t *testing.T) config.ConsumerConfig {
	t.Helper()
	cfg := Config(t)
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.MaxVersions(kversion.V2_8_0()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	result := config.ConsumerConfig{CommandsTopic: "test.commands." + suffix, DLQTopic: "test.dlq." + suffix, Group: "test-group-" + suffix, Workers: 2, BatchSize: 32, ProcessingTimeout: time.Second, CommitTimeout: 2 * time.Second, LagInterval: time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer cancel()
		request := kmsg.NewPtrDeleteTopicsRequest()
		request.TopicNames = []string{result.CommandsTopic, result.DLQTopic}
		for _, name := range request.TopicNames {
			entry := kmsg.NewDeleteTopicsRequestTopic()
			entry.Topic = &name
			request.Topics = append(request.Topics, entry)
		}
		response, err := client.Request(ctx, request)
		if err != nil {
			t.Error(err)
			return
		}
		if len(response.(*kmsg.DeleteTopicsResponse).Topics) != len(request.TopicNames) {
			t.Error("delete response did not confirm every temporary topic")
			return
		}
		for _, topic := range response.(*kmsg.DeleteTopicsResponse).Topics {
			if topic.ErrorCode != 0 && topic.ErrorCode != kerr.UnknownTopicOrPartition.Code {
				t.Error(kerr.ErrorForCode(topic.ErrorCode))
			}
		}
	})
	request := kmsg.NewPtrCreateTopicsRequest()
	for _, name := range []string{result.CommandsTopic, result.DLQTopic} {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic = name
		topic.NumPartitions = 3
		topic.ReplicationFactor = 1
		request.Topics = append(request.Topics, topic)
	}
	response, err := client.Request(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range response.(*kmsg.CreateTopicsResponse).Topics {
		if topic.ErrorCode != 0 {
			detail := ""
			if topic.ErrorMessage != nil {
				detail = *topic.ErrorMessage
			}
			t.Fatalf("create test topic %s: %v: %s", topic.Topic, kerr.ErrorForCode(topic.ErrorCode), detail)
		}
	}

	return result
}

func WaitCommitted(t *testing.T, brokers []string, group, topic string, partition int32, offset int64) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.MaxVersions(kversion.V2_8_0()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	request := kmsg.NewPtrOffsetFetchRequest()
	request.Group = group
	request.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: []int32{partition}}}
	for ctx.Err() == nil {
		response, err := client.Request(ctx, request)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			t.Fatal(err)
		}
		for _, topic := range response.(*kmsg.OffsetFetchResponse).Topics {
			for _, part := range topic.Partitions {
				if part.Partition == partition && part.ErrorCode == 0 && part.Offset >= offset {
					return
				}
			}
		}
	}
	t.Fatalf("group did not commit %s/%d offset %d: %v", topic, partition, offset, ctx.Err())
}
