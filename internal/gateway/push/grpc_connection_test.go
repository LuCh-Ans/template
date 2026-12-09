package push

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	pushv1 "github.com/LuCh-Ans/template/internal/generated/push/v1"
)

type grpcPushStub struct {
	pushv1.UnimplementedPushServiceServer
	call func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s *grpcPushStub) SendPush(ctx context.Context, request *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.call(ctx, request)
}

type connectionStats struct {
	opened atomic.Int64
	closed chan struct{}
	once   sync.Once
}

func (s *connectionStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (s *connectionStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (s *connectionStats) HandleRPC(context.Context, stats.RPCStats) {}
func (s *connectionStats) HandleConn(_ context.Context, event stats.ConnStats) {
	switch event.(type) {
	case *stats.ConnBegin:
		s.opened.Add(1)
	case *stats.ConnEnd:
		s.once.Do(func() { close(s.closed) })
	}
}

func startGRPCPushStub(t *testing.T, handler func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)) (string, *connectionStats) {
	t.Helper()
	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	connections := &connectionStats{closed: make(chan struct{})}
	server := grpc.NewServer(grpc.StatsHandler(connections))
	pushv1.RegisterPushServiceServer(server, &grpcPushStub{call: handler})
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.GracefulStop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return net.JoinHostPort("localhost", port), connections
}

func TestGRPCConnectionReuseAndTracePropagation(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous, previousPropagation := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		otel.SetTextMapPropagator(previousPropagation)
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	tripID, driverID := uuid.New(), uuid.New()
	incoming := make(chan trace.SpanContext, 2)
	address, connections := startGRPCPushStub(t, func(ctx context.Context, request *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		if request.RecipientId != driverID.String() || request.Data["trip_id"] != tripID.String() || request.Kind != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION {
			t.Errorf("wire request=%v", request)
		}
		headers, _ := metadata.FromIncomingContext(ctx)
		carrier := propagation.MapCarrier{}
		for key, values := range headers {
			if len(values) > 0 {
				carrier.Set(key, values[0])
			}
		}
		incoming <- trace.SpanContextFromContext(propagation.TraceContext{}.Extract(ctx, carrier))
		return &pushv1.SendPushResponse{MessageId: request.RequestId}, nil
	})
	gateway, err := NewGRPC(address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gateway.Close)
	ctx, worker := provider.Tracer("test").Start(t.Context(), "positions.request")
	for range 2 {
		if err := gateway.RequestPosition(ctx, tripID, driverID, uuid.NewString()); err != nil {
			t.Fatal(err)
		}
	}
	worker.End()
	if connections.opened.Load() != 1 {
		t.Fatalf("connections=%d", connections.opened.Load())
	}
	spans := recorder.Ended()
	if len(spans) != 3 {
		t.Fatalf("spans=%d", len(spans))
	}
	for _, span := range spans[:2] {
		remote := <-incoming
		if span.Name() != "push.request_position" || span.SpanKind() != trace.SpanKindClient || !span.Parent().Equal(worker.SpanContext()) || !remote.IsRemote() || !remote.WithRemote(false).Equal(span.SpanContext()) {
			t.Fatalf("span=%v,remote=%v", span, remote)
		}
	}
	gateway.Close()
	if gateway.conn.GetState() != connectivity.Shutdown {
		t.Fatal("connection is still open")
	}
	stopCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-connections.closed:
	case <-stopCtx.Done():
		t.Fatal("server did not observe connection closure")
	}
}

func TestGRPCStatusesOverWireWithoutRetry(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			var calls atomic.Int64
			address, _ := startGRPCPushStub(t, func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				calls.Add(1)
				return nil, status.Error(code, "stub response")
			})
			gateway, err := NewGRPC(address, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(gateway.Close)
			err = gateway.RequestPosition(t.Context(), uuid.New(), uuid.New(), uuid.NewString())
			if status.Code(err) != code || calls.Load() != 1 {
				t.Fatalf("error=%v,calls=%d", err, calls.Load())
			}
		})
	}
}
