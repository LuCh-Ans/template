package watchpositions_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/response"
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
	"github.com/LuCh-Ans/template/internal/grpc/trip/watchpositions"
	streams "github.com/LuCh-Ans/template/internal/stream/positions"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type watchServer struct {
	tripv1.UnimplementedTripServiceServer
	handler *watchpositions.Handler
}

func (s *watchServer) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	return s.handler.WatchTripPositions(req, stream)
}

func newClient(t *testing.T, handler *watchpositions.Handler) tripv1.TripServiceClient {
	t.Helper()
	server := grpc.NewServer()
	tripv1.RegisterTripServiceServer(server, &watchServer{handler: handler})
	listener := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///watch", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
		server.Stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return tripv1.NewTripServiceClient(conn)
}

func hub(t *testing.T, capacity int) *streams.Hub {
	t.Helper()
	hub, err := streams.New(capacity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(hub.Close)
	return hub
}

func handler(t *testing.T, uc *MockwatchUseCase) *watchpositions.Handler {
	t.Helper()
	handler, err := watchpositions.New(uc, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func TestWatchBroadcastCancellationAndFinishOverGRPC(t *testing.T) {
	h := hub(t, 4)
	id := uuid.New()
	uc := NewMockwatchUseCase(gomock.NewController(t))
	uc.EXPECT().WatchTripPositions(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (domain.PositionStream, error) { return h.Subscribe(id) }).Times(2)
	client := newClient(t, handler(t, uc))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	firstCtx, disconnect := context.WithCancel(ctx)
	defer disconnect()
	first, err := client.WatchTripPositions(firstCtx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Header(); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Header(); err != nil {
		t.Fatal(err)
	}
	point := domain.Position{ID: 42, TripID: id, RecordedAt: time.Now().UTC()}
	h.Publish(point)
	for _, stream := range []grpc.ServerStreamingClient[tripv1.Position]{first, second} {
		got, err := stream.Recv()
		if err != nil || !proto.Equal(got, convert.PositionToProto(point)) {
			t.Fatalf("point=%v,error=%v", got, err)
		}
	}
	disconnect()
	if _, err := first.Recv(); status.Code(err) != codes.Canceled {
		t.Fatal(err)
	}
	point.ID++
	h.Publish(point)
	h.FinishTrip(id)
	got, err := second.Recv()
	if err != nil || got.Id != point.ID {
		t.Fatalf("last buffered point lost: %v,%v", got, err)
	}
	if _, err := second.Recv(); !errors.Is(err, io.EOF) {
		t.Fatal("finish did not close stream", err)
	}
}

func TestSlowWatchDoesNotBlockFastClient(t *testing.T) {
	h := hub(t, 1)
	id := uuid.New()
	uc := NewMockwatchUseCase(gomock.NewController(t))
	uc.EXPECT().WatchTripPositions(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (domain.PositionStream, error) { return h.Subscribe(id) }).Times(2)
	client := newClient(t, handler(t, uc))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	slow, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	fast, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := slow.Header(); err != nil {
		t.Fatal(err)
	}
	if _, err := fast.Header(); err != nil {
		t.Fatal(err)
	}
	for idPoint := int64(1); idPoint <= 5000; idPoint++ {
		h.Publish(domain.Position{ID: idPoint, TripID: id, RecordedAt: time.Now().UTC()})
		got, err := fast.Recv()
		if err != nil || got.Id != idPoint {
			t.Fatalf("fast subscriber blocked: %v,%v", got, err)
		}
	}
	for {
		_, err := slow.Recv()
		if err != nil {
			if status.Code(err) != codes.ResourceExhausted {
				t.Fatal("slow client not disconnected", err)
			}
			break
		}
	}
	h.FinishTrip(id)
	if _, err := fast.Recv(); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
}

const (
	panicCase   = "panic"
	timeoutCase = "timeout"
)

func TestWatchSendTimeoutAndTransportErrors(t *testing.T) {
	for _, kind := range []string{timeoutCase, "send error", panicCase} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				uc := NewMockwatchUseCase(ctrl)
				stream := NewMockserverStream(ctrl)
				h := hub(t, 1)
				id := uuid.New()
				sub, err := h.Subscribe(id)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				stream.EXPECT().Context().Return(ctx).AnyTimes()
				stream.EXPECT().SendHeader(gomock.Any()).Return(nil)
				uc.EXPECT().WatchTripPositions(ctx, id).Return(sub, nil)
				stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(*tripv1.Position) error {
					switch kind {
					case timeoutCase:
						<-ctx.Done()
						return ctx.Err()
					case panicCase:
						panic("send panic")
					default:
						return status.Error(codes.Unavailable, "transport failed")
					}
				})
				h.Publish(domain.Position{TripID: id})
				err = handler(t, uc).WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream)
				want := codes.Unavailable
				if kind == timeoutCase {
					want = codes.ResourceExhausted
				}
				if kind == panicCase {
					want = codes.Internal
					if response.Cause(err) == err {
						t.Error("panic cause lost")
					}
				}
				if status.Code(err) != want {
					t.Fatalf("error=%v,want %v", err, want)
				}
				// Native gRPC cancels the transport context after the handler returns.
				cancel()
				synctest.Wait()
			})
		})
	}
}

func TestWatchErrors(t *testing.T) {
	for _, tc := range []struct {
		cause error
		code  codes.Code
	}{{domain.ErrTripNotFound, codes.NotFound}, {domain.ErrTripCompleted, codes.FailedPrecondition}, {domain.ErrPositionStreamStopped, codes.Unavailable}, {errors.New("database failure"), codes.Internal}} {
		t.Run(tc.code.String(), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			uc := NewMockwatchUseCase(ctrl)
			stream := NewMockserverStream(ctrl)
			id := uuid.New()
			stream.EXPECT().Context().Return(t.Context())
			uc.EXPECT().WatchTripPositions(t.Context(), id).Return(nil, tc.cause)
			err := handler(t, uc).WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream)
			if status.Code(err) != tc.code {
				t.Fatal(err)
			}
		})
	}
	ctrl := gomock.NewController(t)
	uc := NewMockwatchUseCase(ctrl)
	stream := NewMockserverStream(ctrl)
	h := handler(t, uc)
	for _, request := range []*tripv1.WatchTripPositionsRequest{nil, {}, {TripId: "invalid"}} {
		if err := h.WatchTripPositions(request, stream); status.Code(err) != codes.InvalidArgument {
			t.Fatal(err)
		}
	}
	uc.EXPECT().Close()
	h.Close()
	if _, err := watchpositions.New(uc, 0); err == nil {
		t.Fatal("accepted zero timeout")
	}
}
