//go:build integration

package container

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
)

func createWatchTrip(t *testing.T, ctx context.Context, client tripv1.TripServiceClient) *tripv1.Trip {
	t.Helper()
	trip, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3}, Price: 1450})
	if err != nil {
		t.Fatal(err)
	}
	return trip
}

func TestContainerWatchBroadcastsHTTPAndGRPCPositionsThenFinishes(t *testing.T) {
	client, server, _ := grpcTestApp(t, testKafkaConfig(t))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	trip := createWatchTrip(t, ctx, client)
	first, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: trip.Id})
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: trip.Id})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Header(); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Header(); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Microsecond)
	saved, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: trip.Id, Coordinates: &tripv1.Coordinates{Latitude: 59.91, Longitude: 30.31}, RecordedAt: timestamppb.New(at)})
	if err != nil {
		t.Fatal(err)
	}
	for _, stream := range []interface {
		Recv() (*tripv1.Position, error)
	}{first, second} {
		got, err := stream.Recv()
		if err != nil || !proto.Equal(got, saved) {
			t.Fatalf("gRPC position=%v,error=%v", got, err)
		}
	}
	body, err := json.Marshal(map[string]any{"coordinates": map[string]float64{testLatitudeField: 59.92, testLongitudeField: 30.32}, "recorded_at": at.Add(-time.Second).Format(time.RFC3339Nano)})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/v1/trips/"+trip.Id+"/positions", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusCreated {
		t.Fatal(response.StatusCode)
	}
	point1, err := first.Recv()
	if err != nil {
		t.Fatal(err)
	}
	point2, err := second.Recv()
	if err != nil || !proto.Equal(point1, point2) || point1.TripId != trip.Id || !point1.RecordedAt.AsTime().Equal(at.Add(-time.Second)) {
		t.Fatalf("HTTP broadcast=%v/%v,error=%v", point1, point2, err)
	}
	// A completed-trip coordinate must not reach any existing watcher.
	request, err = http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/v1/trips/"+trip.Id+"/finish", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err = server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatal(response.StatusCode)
	}
	for _, stream := range []interface {
		Recv() (*tripv1.Position, error)
	}{first, second} {
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatal("finish left stream open", err)
		}
	}
	completed, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: trip.Id})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := completed.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	if _, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: trip.Id, Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(at)}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
}

func TestContainerShutdownClosesOpenWatch(t *testing.T) {
	client, _, app := grpcTestApp(t, testKafkaConfig(t))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	trip := createWatchTrip(t, ctx, client)
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: trip.Id})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}
	shutdownCtx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if err := app.GRPCServer.Shutdown(shutdownCtx); err != nil {
		t.Fatal("graceful shutdown waited for idle subscription", err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
}
