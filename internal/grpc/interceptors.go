package grpcapi

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/LuCh-Ans/template/internal/grpc/response"
)

type observer struct {
	logger   *slog.Logger
	duration metric.Float64Histogram
	tracer   trace.Tracer
}

func newObserver(logger *slog.Logger) (*observer, error) {
	duration, err := otel.Meter("trip-service/grpc").Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return &observer{logger: logger, duration: duration, tracer: otel.Tracer("trip-service/grpc")}, nil
}

func (o *observer) begin(ctx context.Context, method string) (context.Context, func(error, any)) {
	carrier := propagation.MapCarrier{}
	if headers, ok := metadata.FromIncomingContext(ctx); ok {
		for key, values := range headers {
			if len(values) > 0 {
				carrier.Set(key, values[0])
			}
		}
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)
	service, name, _ := strings.Cut(strings.TrimPrefix(method, "/"), "/")
	attrs := []attribute.KeyValue{attribute.String("rpc.system", "grpc"), attribute.String("rpc.service", service), attribute.String("rpc.method", name)}
	ctx, span := o.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(attrs...))
	started := time.Now()
	return ctx, func(err error, recovered any) {
		defer span.End()
		code := status.Code(err)
		attrs = append(attrs, attribute.Int("rpc.grpc.status_code", int(code)))
		span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
		o.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attrs...))
		fields := []any{"rpc.method", name, "rpc.grpc.status_code", code.String(), "duration", time.Since(started)}
		if err != nil {
			diagnostic := response.Cause(err)
			span.RecordError(diagnostic)
			span.SetStatus(otelcodes.Error, code.String())
			fields = append(fields, "error", diagnostic)
		}
		switch {
		case recovered != nil:
			fields = append(fields, "panic", fmt.Sprint(recovered), "stack", string(debug.Stack()))
			o.logger.ErrorContext(ctx, "grpc request panicked", fields...)
		case code == codes.Internal:
			o.logger.ErrorContext(ctx, "grpc request handled", fields...)
		default:
			o.logger.InfoContext(ctx, "grpc request handled", fields...)
		}
	}
}

func (o *observer) unary(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (reply any, err error) {
	ctx, finish := o.begin(ctx, info.FullMethod)
	defer func() {
		recovered := recover()
		if recovered != nil {
			reply, err = nil, status.Error(codes.Internal, "internal server error")
		}
		finish(err, recovered)
	}()
	return handler(ctx, request)
}

func (o *observer) stream(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	ctx, finish := o.begin(stream.Context(), info.FullMethod)
	defer func() {
		recovered := recover()
		if recovered != nil {
			err = status.Error(codes.Internal, "internal server error")
		}
		finish(err, recovered)
	}()
	return handler(service, &contextStream{ServerStream: stream, ctx: ctx})
}

type contextStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *contextStream) Context() context.Context { return s.ctx }
