package push

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/LuCh-Ans/template/internal/generated/push/v1"
)

// GRPCGateway owns a single connection for the entire worker pool.
type GRPCGateway struct {
	conn     *grpc.ClientConn
	client   pushServiceClient
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func NewGRPC(address string, timeout time.Duration) (*GRPCGateway, error) {
	host, port, err := net.SplitHostPort(address)
	number, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || host == "" || strings.ContainsAny(host, " \t\r\n") || number < 1 || number > 65535 {
		return nil, fmt.Errorf("push gRPC address must be host:port with a port in [1, 65535]")
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("push timeout must be positive, got %s", timeout)
	}
	duration, err := otel.Meter("trip-service/push").Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("initialize push gRPC metrics: %w", err)
	}
	conn, err := grpc.NewClient(address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
	)
	if err != nil {
		return nil, fmt.Errorf("initialize push gRPC connection: %w", err)
	}
	return &GRPCGateway{conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout, tracer: otel.Tracer("trip-service/push"), duration: duration}, nil
}

func (g *GRPCGateway) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID, requestID string) (err error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	attrs := []attribute.KeyValue{attribute.String("rpc.system", "grpc"), attribute.String("rpc.service", "tripgo.push.v1.PushService"), attribute.String("rpc.method", "SendPush")}
	ctx, span := g.tracer.Start(ctx, "push.request_position", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...), trace.WithAttributes(attribute.String("request_id", requestID)))
	started := time.Now()
	defer func() {
		code := status.Code(err)
		span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
		g.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(append(attrs, attribute.Int("rpc.grpc.status_code", int(code)))...))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(otelcodes.Error, "push request failed")
			span.SetAttributes(attribute.String("error.type", code.String()))
		}
		span.End()
	}()
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	headers, _ := metadata.FromOutgoingContext(ctx)
	headers = headers.Copy()
	for key, value := range carrier {
		headers.Set(key, value)
	}
	ctx = metadata.NewOutgoingContext(ctx, headers)
	_, err = g.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId: requestID, RecipientId: driverID.String(), Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{"trip_id": tripID.String()},
	})
	if err != nil {
		return &RPCError{Err: err, contextErr: ctx.Err()}
	}
	return nil
}

// Close is called only after workers have finished their outgoing calls.
func (g *GRPCGateway) Close() { _ = g.conn.Close() }
