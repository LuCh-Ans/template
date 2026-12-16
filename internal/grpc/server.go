package grpcapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
)

const tripServiceName = "tripgo.trip.v1.TripService"

type Server struct {
	server       *grpc.Server
	health       *health.Server
	logger       *slog.Logger
	stopOnce     sync.Once
	stopped      chan struct{}
	closeStreams func()
}

type Handlers struct {
	Create         tripCreator
	Get            tripGetter
	Finish         tripFinisher
	AddPosition    positionAdder
	ListPositions  positionLister
	WatchPositions positionWatcher
}

func New(handlers Handlers, logger *slog.Logger) (*Server, error) {
	if handlers.Create == nil || handlers.Get == nil || handlers.Finish == nil || handlers.AddPosition == nil || handlers.ListPositions == nil || handlers.WatchPositions == nil {
		return nil, fmt.Errorf("all six gRPC handlers are required")
	}
	observer, err := newObserver(logger)
	if err != nil {
		return nil, fmt.Errorf("initialize gRPC telemetry: %w", err)
	}
	transport := grpc.NewServer(
		grpc.ChainUnaryInterceptor(observer.unary),
		grpc.ChainStreamInterceptor(observer.stream),
	)
	tripv1.RegisterTripServiceServer(transport, &tripService{handlers: handlers})
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthv1.HealthCheckResponse_NOT_SERVING)
	healthServer.SetServingStatus(tripServiceName, healthv1.HealthCheckResponse_NOT_SERVING)
	healthv1.RegisterHealthServer(transport, healthServer)
	reflection.Register(transport)
	return &Server{server: transport, health: healthServer, logger: logger, stopped: make(chan struct{}), closeStreams: handlers.WatchPositions.Close}, nil
}

func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	return s.Serve(listener)
}

// Serve transfers ownership of listener to the gRPC transport.
func (s *Server) Serve(listener net.Listener) error {
	s.health.SetServingStatus("", healthv1.HealthCheckResponse_SERVING)
	s.health.SetServingStatus(tripServiceName, healthv1.HealthCheckResponse_SERVING)
	s.logger.Info("grpc server started", "addr", listener.Addr().String())
	if err := s.server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve gRPC: %w", err)
	}
	return nil
}

// Shutdown drains accepted calls; Stop is used only after the common deadline.
func (s *Server) Shutdown(ctx context.Context) error {
	s.stopOnce.Do(func() {
		s.health.Shutdown()
		s.closeStreams()
		go func() {
			s.server.GracefulStop()
			s.logger.Info("grpc server stopped")
			close(s.stopped)
		}()
	})
	select {
	case <-s.stopped:
		return nil
	case <-ctx.Done():
		s.server.Stop()
		return fmt.Errorf("shutdown gRPC: %w", ctx.Err())
	}
}

type tripService struct {
	tripv1.UnimplementedTripServiceServer
	handlers Handlers
}

func (s *tripService) GetTrip(ctx context.Context, request *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.handlers.Get.GetTrip(ctx, request)
}

func (s *tripService) CreateTrip(ctx context.Context, request *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.handlers.Create.CreateTrip(ctx, request)
}

func (s *tripService) FinishTrip(ctx context.Context, request *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.handlers.Finish.FinishTrip(ctx, request)
}

func (s *tripService) AddPosition(ctx context.Context, request *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.handlers.AddPosition.AddPosition(ctx, request)
}

func (s *tripService) ListPositions(ctx context.Context, request *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.handlers.ListPositions.ListPositions(ctx, request)
}

func (s *tripService) WatchTripPositions(request *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	return s.handlers.WatchPositions.WatchTripPositions(request, stream)
}
