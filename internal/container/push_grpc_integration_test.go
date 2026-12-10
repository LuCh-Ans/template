//go:build integration

package container

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/LuCh-Ans/template/internal/config"
	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	pushv1 "github.com/LuCh-Ans/template/internal/generated/push/v1"
	"github.com/LuCh-Ans/template/internal/infra/postgres/transaction"
	triprepo "github.com/LuCh-Ans/template/internal/repository/trip"
)

type pipelinePushStub struct {
	pushv1.UnimplementedPushServiceServer
	received chan *pushv1.SendPushRequest
	release  <-chan struct{}
	accepted atomic.Bool
}

func (s *pipelinePushStub) SendPush(ctx context.Context, request *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	select {
	case s.received <- proto.Clone(request).(*pushv1.SendPushRequest):
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	select {
	case <-s.release:
		s.accepted.Store(true)
		return &pushv1.SendPushResponse{MessageId: request.RequestId}, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func startPipelinePush(t *testing.T, stub *pipelinePushStub) string {
	t.Helper()
	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), "tcp", testListenAddress)
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, stub)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.GracefulStop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return listener.Addr().String()
}

func TestContainerGRPCPushPipelineAndShutdown(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	releasePush := func() { releaseOnce.Do(func() { close(release) }) }
	defer releasePush()
	stub := &pipelinePushStub{received: make(chan *pushv1.SendPushRequest, 1), release: release}
	address := startPipelinePush(t, stub)
	cfg := testAppConfig(t, testKafkaConfig(t))
	cfg.Positions.CheckInterval = 10 * time.Millisecond
	cfg.Positions.StaleAfter = time.Second
	cfg.Push = config.PushConfig{Transport: config.PushTransportGRPC, GRPCAddr: address, RequestTimeout: 5 * time.Second}
	app, closeApp := newTestApp(t, cfg)
	// On an early failure release Push before the app cleanup waits for workers.
	t.Cleanup(releasePush)
	repo := triprepo.NewTripRepository(transaction.NewTxManager(app.pool, time.Second), time.Second)
	trip := integrationPipelineTrip()
	if err := repo.Create(t.Context(), trip); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(context.WithoutCancel(t.Context())); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), cfg.ShutdownTimeout)
	defer cancel()
	var received *pushv1.SendPushRequest
	select {
	case received = <-stub.received:
	case <-ctx.Done():
		t.Fatal("worker did not reach gRPC Push")
	}
	if received.RequestId == "" || received.RecipientId != trip.DriverID.String() || received.Data["trip_id"] != trip.ID.String() || received.Kind != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION {
		t.Fatalf("push=%v", received)
	}
	payload := `{"coordinates":{"latitude":59.93,"longitude":30.3},"recorded_at":"` + time.Now().UTC().Format(time.RFC3339Nano) + `"}`
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/trips/"+trip.ID.String()+"/positions", strings.NewReader(payload))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	app.Server.Handler.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("position status=%d,body=%s", response.Code, response.Body.String())
	}
	flush := app.shutdownTelemetry
	app.shutdownTelemetry = func(ctx context.Context) error {
		if !stub.accepted.Load() {
			t.Error("infrastructure closed before gRPC Push completed")
		}
		return flush(ctx)
	}
	done := make(chan struct{})
	go func() { defer close(done); closeApp() }()
	releasePush()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("gRPC Push did not drain during shutdown")
	}
	if !stub.accepted.Load() || app.pool.Stat().TotalConns() != 0 {
		t.Fatalf("accepted=%v,connections=%d", stub.accepted.Load(), app.pool.Stat().TotalConns())
	}
}

func integrationPipelineTrip() domain.Trip {
	return domain.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		Start: domain.Point{}, End: domain.Point{}, Price: 1450,
		Status: domain.StatusActive, StartedAt: time.Now().UTC().Add(-time.Hour),
	}
}
