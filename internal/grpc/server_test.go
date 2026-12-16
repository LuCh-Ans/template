package grpcapi_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	grpcapi "github.com/LuCh-Ans/template/internal/grpc"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type trackedListener struct {
	net.Listener
	once   sync.Once
	closed chan struct{}
}

func (l *trackedListener) Close() error {
	err := l.Listener.Close()
	l.once.Do(func() { close(l.closed) })
	return err
}

func startServer(t *testing.T, getter *MocktripGetter, logger *slog.Logger) (*grpcapi.Server, *grpc.ClientConn, <-chan struct{}) {
	t.Helper()
	ctrl := gomock.NewController(t)
	return startServerWithHandlers(t, grpcapi.Handlers{
		Get: getter, Create: NewMocktripCreator(ctrl), Finish: NewMocktripFinisher(ctrl),
		AddPosition: NewMockpositionAdder(ctrl), ListPositions: NewMockpositionLister(ctrl), WatchPositions: NewMockpositionWatcher(ctrl),
	}, logger)
}

func startServerWithHandlers(t *testing.T, handlers grpcapi.Handlers, logger *slog.Logger) (*grpcapi.Server, *grpc.ClientConn, <-chan struct{}) {
	t.Helper()
	if watcher, ok := handlers.WatchPositions.(*MockpositionWatcher); ok {
		watcher.EXPECT().Close().Times(1)
	}
	server, err := grpcapi.New(handlers, logger)
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	tracked := &trackedListener{Listener: listener, closed: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- server.Serve(tracked) }()
	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	)
	if err != nil {
		if shutdownErr := server.Shutdown(t.Context()); shutdownErr != nil {
			t.Error(shutdownErr)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return server, conn, tracked.closed
}

func testLogger() *slog.Logger { return slog.New(slog.NewJSONHandler(io.Discard, nil)) }

func TestServerGetTripHealthAndReflection(t *testing.T) {
	getter := NewMocktripGetter(gomock.NewController(t))
	getter.EXPECT().GetTrip(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *tripv1.GetTripRequest) (*tripv1.Trip, error) {
		if request.TripId != "requested-trip" {
			t.Errorf("request=%v", request)
		}
		return &tripv1.Trip{Id: request.TripId, Price: 1450}, nil
	})
	_, conn, _ := startServer(t, getter, testLogger())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{TripId: "requested-trip"})
	if err != nil || got.GetPrice() != 1450 {
		t.Fatalf("response=%v, error=%v", got, err)
	}
	for _, service := range []string{"", "tripgo.trip.v1.TripService"} {
		health, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: service})
		if err != nil || health.GetStatus() != healthv1.HealthCheckResponse_SERVING {
			t.Fatalf("health=%v, error=%v", health, err)
		}
	}
	stream, err := reflectionv1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&reflectionv1.ServerReflectionRequest{MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{ListServices: ""}}); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	services, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, service := range services.GetListServicesResponse().GetService() {
		if service.Name == "tripgo.trip.v1.TripService" {
			found = true
		}
	}
	if !found {
		t.Fatalf("trip service missing: %v", services)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("reflection end=%v", err)
	}
}

func TestServerRecoversPanicAndContinues(t *testing.T) {
	getter := NewMocktripGetter(gomock.NewController(t))
	gomock.InOrder(
		getter.EXPECT().GetTrip(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error) { panic("private failure") }),
		getter.EXPECT().GetTrip(gomock.Any(), gomock.Any()).Return(&tripv1.Trip{Id: "next"}, nil),
	)
	_, conn, _ := startServer(t, getter, testLogger())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := tripv1.NewTripServiceClient(conn)
	if _, err := client.GetTrip(ctx, &tripv1.GetTripRequest{}); status.Code(err) != codes.Internal || status.Convert(err).Message() != "internal server error" {
		t.Fatalf("panic response=%v", err)
	}
	if got, err := client.GetTrip(ctx, &tripv1.GetTripRequest{}); err != nil || got.GetId() != "next" {
		t.Fatalf("next response=%v, error=%v", got, err)
	}
}

func TestServerShutdownDrainsActiveCall(t *testing.T) {
	getter := NewMocktripGetter(gomock.NewController(t))
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseCall := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCall()
	getter.EXPECT().GetTrip(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *tripv1.GetTripRequest) (*tripv1.Trip, error) {
		close(entered)
		select {
		case <-release:
			return &tripv1.Trip{Id: "finished"}, nil
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	})
	server, conn, listenerClosed := startServer(t, getter, testLogger())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	callDone := make(chan error, 1)
	go func() {
		_, err := tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{})
		callDone <- err
	}()
	<-entered
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- server.Shutdown(ctx) }()
	<-listenerClosed
	select {
	case err := <-shutdownDone:
		t.Fatalf("shutdown returned before call completed: %v", err)
	default:
	}
	releaseCall()
	if err := <-callDone; err != nil {
		t.Fatal(err)
	}
	if err := <-shutdownDone; err != nil {
		t.Fatal(err)
	}
}

func TestServerShutdownCancelsCallWhenBudgetEnds(t *testing.T) {
	getter := NewMocktripGetter(gomock.NewController(t))
	entered, exited := make(chan struct{}), make(chan struct{})
	getter.EXPECT().GetTrip(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *tripv1.GetTripRequest) (*tripv1.Trip, error) {
		close(entered)
		<-ctx.Done()
		close(exited)
		return nil, status.FromContextError(ctx.Err()).Err()
	})
	server, conn, _ := startServer(t, getter, testLogger())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	callDone := make(chan error, 1)
	go func() {
		_, err := tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{})
		callDone <- err
	}()
	<-entered
	stopCtx, stop := context.WithCancel(ctx)
	stop()
	if err := server.Shutdown(stopCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown error=%v", err)
	}
	<-exited
	if err := <-callDone; err == nil {
		t.Fatal("interrupted call succeeded")
	}
}

func TestServerRejectsMissingHandlers(t *testing.T) {
	if _, err := grpcapi.New(grpcapi.Handlers{}, testLogger()); err == nil {
		t.Fatal("incomplete service accepted")
	}
}
