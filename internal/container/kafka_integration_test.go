//go:build integration

package container

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/LuCh-Ans/template/internal/config"
	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	kafkatest "github.com/LuCh-Ans/template/internal/testutil/kafka"
)

func testKafkaConfig(t *testing.T) config.KafkaConfig { t.Helper(); return kafkatest.Config(t) }

func TestContainerFinishPublishesCommittedEvents(t *testing.T) {
	cfg := testKafkaConfig(t)
	reader := kafkatest.Reader(t, cfg)
	client, server := grpcTestAppWithKafka(t, cfg)
	finished := finishOverBothTransports(t, client, server)
	records := kafkatest.Read(t, reader, finished[0].Id, finished[1].Id)
	for _, trip := range finished {
		record := records[trip.Id]
		var payload struct {
			EventID    string    `json:"event_id"`
			EventType  string    `json:"event_type"`
			TripID     string    `json:"trip_id"`
			UserID     string    `json:"user_id"`
			DriverID   string    `json:"driver_id"`
			Price      int64     `json:"price"`
			StartedAt  time.Time `json:"started_at"`
			FinishedAt time.Time `json:"finished_at"`
			OccurredAt time.Time `json:"occurred_at"`
		}
		if err := json.Unmarshal(record.Value, &payload); err != nil {
			t.Fatal(err)
		}
		if _, err := uuid.Parse(payload.EventID); err != nil {
			t.Fatal(err)
		}
		if payload.TripID != trip.Id || payload.UserID != trip.UserId || payload.DriverID != trip.DriverId || payload.Price != trip.Price || payload.EventType != domain.TripCompletedEventType || !payload.StartedAt.Equal(trip.StartedAt.AsTime()) || !payload.FinishedAt.Equal(trip.FinishedAt.AsTime()) || payload.OccurredAt.Before(payload.FinishedAt) {
			t.Fatalf("event=%s,trip=%v", record.Value, trip)
		}
		headers := map[string]string{}
		for _, header := range record.Headers {
			headers[header.Key] = string(header.Value)
		}
		if headers["event_id"] != payload.EventID || headers["event_type"] != payload.EventType || headers["content-type"] != "application/json" || headers["traceparent"] == "" {
			t.Fatalf("headers=%v", headers)
		}
	}
}

func TestContainerFinishSurvivesKafkaFailure(t *testing.T) {
	listener, err := net.Listen("tcp", testListenAddress)
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := testKafkaConfig(t)
	cfg.Brokers = []string{address}
	cfg.PublishTimeout = 100 * time.Millisecond
	client, server := grpcTestAppWithKafka(t, cfg)
	finishOverBothTransports(t, client, server)
}

func finishOverBothTransports(t *testing.T, client tripv1.TripServiceClient, server *httptest.Server) []*tripv1.Trip {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	finished := make([]*tripv1.Trip, 0, 2)
	for _, transport := range []string{config.PushTransportHTTP, "grpc"} {
		created, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), Price: 1450, StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3}})
		if err != nil {
			t.Fatal(err)
		}
		if transport == config.PushTransportHTTP {
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/v1/trips/"+created.Id+"/finish", nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := server.Client().Do(request)
			if err != nil {
				t.Fatal(err)
			}
			if err := response.Body.Close(); err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != http.StatusOK {
				t.Fatalf("finish HTTP status=%d", response.StatusCode)
			}
		} else if _, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: created.Id}); err != nil {
			t.Fatal(err)
		}
		trip, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: created.Id})
		if err != nil || trip.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED || trip.GetFinishedAt() == nil {
			t.Fatalf("committed trip=%v,error=%v", trip, err)
		}
		assertHTTPTrip(t, ctx, server, trip)
		finished = append(finished, trip)
	}
	return finished
}

func testConsumerConfig(t *testing.T) config.ConsumerConfig {
	t.Helper()
	return kafkatest.ConsumerConfig(t)
}
