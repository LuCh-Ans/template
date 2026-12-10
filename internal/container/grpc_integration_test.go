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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/LuCh-Ans/template/internal/config"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
)

const (
	testLatitudeField  = "latitude"
	testLongitudeField = "longitude"
	testListenAddress  = "127.0.0.1:0"
	testOTelProtocol   = "http/protobuf"
	testServiceVersion = "test"
	testServiceName    = "trip-service"
)

func grpcTestApp(t *testing.T) (tripv1.TripServiceClient, *httptest.Server) {
	t.Helper()
	return grpcTestAppWithKafka(t, testKafkaConfig(t))
}

func grpcTestAppWithKafka(t *testing.T, kafkaConfig config.KafkaConfig) (tripv1.TripServiceClient, *httptest.Server) {
	t.Helper()
	client, server, _ := grpcTestAppWithContainer(t, kafkaConfig)
	return client, server
}

func grpcTestAppWithContainer(t *testing.T, kafkaConfig config.KafkaConfig) (tripv1.TripServiceClient, *httptest.Server, *Container) {
	t.Helper()
	database := isolatedDatabase(t)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)
	cfg := config.Config{
		WatchPositions:  config.WatchPositionsConfig{BufferSize: 16, SendTimeout: time.Second},
		Consumer:        testConsumerConfig(t),
		Kafka:           kafkaConfig,
		HTTP:            config.HTTPConfig{Addr: testListenAddress, ReadHeaderTimeout: time.Second},
		GRPC:            config.GRPCConfig{Addr: testListenAddress},
		DB:              config.DBConfig{URL: database, MaxConns: 4, ConnectTimeout: time.Second, QueryTimeout: time.Second, MaxConnLifetime: time.Hour},
		Telemetry:       config.TelemetryConfig{ServiceName: testServiceName, ServiceVersion: testServiceVersion, Endpoint: collector.URL, Protocol: testOTelProtocol, ExportTimeout: time.Second, BatchTimeout: time.Second},
		Positions:       config.PositionsConfig{Workers: 1, QueueSize: 4, ScanBatchSize: 100, CheckInterval: time.Hour, StaleAfter: time.Hour},
		Push:            config.PushConfig{Transport: config.PushTransportHTTP, HTTPURL: collector.URL, RequestTimeout: time.Second},
		ShutdownTimeout: 5 * time.Second, IdempotencyTTL: time.Hour,
	}
	app, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		if err := app.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	listener := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() { done <- app.GRPCServer.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///grpc-lifecycle", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		if err := app.GRPCServer.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	httpServer := httptest.NewServer(app.Server.Handler)
	t.Cleanup(httpServer.Close)
	return tripv1.NewTripServiceClient(conn), httpServer, app
}

func TestContainerGRPCTripLifecycle(t *testing.T) {
	client, httpServer := grpcTestApp(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	request := &tripv1.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3}, Price: 1450}
	created, err := client.CreateTrip(ctx, request)
	if err != nil || created.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE {
		t.Fatalf("created=%v,error=%v", created, err)
	}
	assertBusinessErrors(t, ctx, client, request, created.Id)
	empty, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: created.Id})
	if err != nil || len(empty.GetPositions()) != 0 {
		t.Fatalf("empty=%v,error=%v", empty, err)
	}
	at := time.Now().UTC().Truncate(time.Microsecond).Add(-10 * time.Second)
	points := make([]*tripv1.Position, 0, 3)
	for _, when := range []time.Time{at.Add(2 * time.Second), at, at} {
		point, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: created.Id, Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(when)})
		if err != nil {
			t.Fatal(err)
		}
		points = append(points, point)
	}
	got, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: created.Id})
	if err != nil || !got.GetLastPositionAt().AsTime().Equal(at.Add(2*time.Second)) {
		t.Fatalf("last position=%v,error=%v", got, err)
	}
	filtered, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: created.Id, From: timestamppb.New(at), To: timestamppb.New(at), Limit: 1})
	if err != nil || len(filtered.GetPositions()) != 1 || !proto.Equal(filtered.Positions[0], points[1]) {
		t.Fatalf("filtered=%v,error=%v", filtered, err)
	}
	finished, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: created.Id})
	if err != nil || finished.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED || finished.GetFinishedAt() == nil {
		t.Fatalf("finished=%v,error=%v", finished, err)
	}
	if _, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: created.Id}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("repeated finish=%v", err)
	}
	if _, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: created.Id, Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(at)}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("position after finish=%v", err)
	}
	assertHTTPTrip(t, ctx, httpServer, finished)
	listed, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: created.Id})
	if err != nil || len(listed.GetPositions()) != 3 || listed.Positions[0].Id != points[1].Id || listed.Positions[1].Id != points[2].Id || listed.Positions[2].Id != points[0].Id {
		t.Fatalf("route=%v,error=%v", listed, err)
	}
}

func assertBusinessErrors(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, request *tripv1.CreateTripRequest, id string) {
	t.Helper()
	if _, err := client.CreateTrip(ctx, request); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("busy driver=%v", err)
	}
	invalid := proto.Clone(request).(*tripv1.CreateTripRequest)
	invalid.Price = -1
	if _, err := client.CreateTrip(ctx, invalid); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid price=%v", err)
	}
	if _, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: uuid.NewString()}); status.Code(err) != codes.NotFound {
		t.Fatalf("missing trip=%v", err)
	}
	if _, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, Coordinates: &tripv1.Coordinates{Latitude: 91}, RecordedAt: timestamppb.Now()}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid coordinate=%v", err)
	}
	if _, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(time.Time{})}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("zero recorded_at=%v", err)
	}
	if _, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id, Limit: -1}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("negative limit=%v", err)
	}
	if _, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id, From: timestamppb.New(time.Unix(2, 0)), To: timestamppb.New(time.Unix(1, 0))}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("reversed range=%v", err)
	}
}

func assertHTTPTrip(t *testing.T, ctx context.Context, server *httptest.Server, want *tripv1.Trip) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/v1/trips/"+want.Id, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := response.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	var trip struct {
		ID       string `json:"id"`
		UserID   string `json:"user_id"`
		DriverID string `json:"driver_id"`
		Status   string `json:"status"`
		Price    int64  `json:"price"`
	}
	if err := json.NewDecoder(response.Body).Decode(&trip); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || trip.ID != want.Id || trip.UserID != want.UserId || trip.DriverID != want.DriverId || trip.Status != "completed" || trip.Price != want.Price {
		t.Fatalf("HTTP trip=%+v,status=%d", trip, response.StatusCode)
	}
}
