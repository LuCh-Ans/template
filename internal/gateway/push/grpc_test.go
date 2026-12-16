package push

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/LuCh-Ans/template/internal/generated/push/v1"
)

const testGRPCAddress = "localhost:9090"

func newTestGRPCGateway(t *testing.T) *GRPCGateway {
	t.Helper()
	gateway, err := NewGRPC(testGRPCAddress, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gateway.Close)
	return gateway
}

func TestGRPCRequestContract(t *testing.T) {
	gateway := newTestGRPCGateway(t)
	client := NewMockpushServiceClient(gomock.NewController(t))
	gateway.client = client
	tripID, driverID, requestID := uuid.New(), uuid.New(), uuid.NewString()
	ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("test-header", "preserved"))
	client.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, request *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
		if request.RequestId != requestID || request.RecipientId != driverID.String() || request.Kind != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION || len(request.Data) != 1 || request.Data["trip_id"] != tripID.String() {
			t.Errorf("request=%v", request)
		}
		headers, _ := metadata.FromOutgoingContext(ctx)
		if got := headers.Get("test-header"); len(got) != 1 || got[0] != "preserved" {
			t.Errorf("metadata=%v", headers)
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > time.Second {
			t.Error("missing request deadline")
		}
		return &pushv1.SendPushResponse{MessageId: "accepted"}, nil
	})
	if err := gateway.RequestPosition(ctx, tripID, driverID, requestID); err != nil {
		t.Fatal(err)
	}
}

func TestGRPCErrorCodesMetricsAndLogs(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	gateway := newTestGRPCGateway(t)
	client := NewMockpushServiceClient(gomock.NewController(t))
	gateway.client = client
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Internal} {
		t.Run(code.String(), func(t *testing.T) {
			failure := status.Error(code, "push response")
			client.EXPECT().SendPush(gomock.Any(), gomock.Any()).Return(&pushv1.SendPushResponse{}, failure).Times(1)
			err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New(), uuid.NewString())
			if status.Code(err) != code {
				t.Fatalf("error=%v, want %s", err, code)
			}
			if code == codes.OK {
				return
			}
			var rpcError *RPCError
			if !errors.As(err, &rpcError) || !errors.Is(err, failure) {
				t.Fatalf("lost cause: %v", err)
			}
			var logs bytes.Buffer
			slog.New(slog.NewJSONHandler(&logs, nil)).Warn("request position failed", "error", err)
			var record struct {
				Error struct {
					Code string `json:"rpc.grpc.status_code"`
				} `json:"error"`
			}
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			if record.Error.Code != code.String() {
				t.Fatalf("log=%s", logs.String())
			}
		})
	}
	assertGRPCMetrics(t, reader)
}

func assertGRPCMetrics(t *testing.T, reader *sdkmetric.ManualReader) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	counts := map[int64]uint64{}
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "rpc.client.duration" {
				continue
			}
			if instrument.Unit != "s" {
				t.Errorf("unit=%s", instrument.Unit)
			}
			for _, point := range instrument.Data.(metricdata.Histogram[float64]).DataPoints {
				code, _ := point.Attributes.Value("rpc.grpc.status_code")
				method, _ := point.Attributes.Value("rpc.method")
				if method.AsString() != "SendPush" {
					t.Errorf("method=%v", method)
				}
				if _, ok := point.Attributes.Value("request_id"); ok {
					t.Error("request ID became a metric label")
				}
				counts[code.AsInt64()] += point.Count
			}
		}
	}
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Internal} {
		if counts[int64(code)] != 1 {
			t.Fatalf("metric counts=%v", counts)
		}
	}
}

func TestGRPCTimeoutAndCancellation(t *testing.T) {
	for _, cancelCaller := range []bool{false, true} {
		t.Run(map[bool]string{false: "timeout", true: "caller cancellation"}[cancelCaller], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gateway := newTestGRPCGateway(t)
				client := NewMockpushServiceClient(gomock.NewController(t))
				gateway.client = client
				entered := make(chan struct{})
				client.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
					close(entered)
					<-ctx.Done()
					return nil, ctx.Err()
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				result := make(chan error, 1)
				started := time.Now()
				go func() { result <- gateway.RequestPosition(ctx, uuid.New(), uuid.New(), "timeout-request") }()
				<-entered
				want, code := context.DeadlineExceeded, codes.DeadlineExceeded
				if cancelCaller {
					cancel()
					want, code = context.Canceled, codes.Canceled
				}
				err := <-result
				if !errors.Is(err, want) || status.Code(err) != code {
					t.Fatalf("error=%v, want %v", err, want)
				}
				if !cancelCaller && time.Since(started) != time.Second {
					t.Fatalf("timeout elapsed=%v", time.Since(started))
				}
			})
		})
	}
}

func TestGRPCGatewayConfig(t *testing.T) {
	for _, address := range []string{"", ":9090", "http://push.test:9090", "push.test:bad", "push.test:0", "push.test:65536", " push.test:9090"} {
		if _, err := NewGRPC(address, time.Second); err == nil {
			t.Fatalf("invalid address accepted: %q", address)
		}
	}
	for _, timeout := range []time.Duration{0, -time.Second} {
		if _, err := NewGRPC(testGRPCAddress, timeout); err == nil {
			t.Fatalf("invalid timeout accepted: %v", timeout)
		}
	}
}
