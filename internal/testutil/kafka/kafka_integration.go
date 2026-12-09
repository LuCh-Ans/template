//go:build integration

package kafkatest

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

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
