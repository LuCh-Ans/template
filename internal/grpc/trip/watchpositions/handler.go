package watchpositions

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/response"
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
)

type Handler struct {
	usecase watchUseCase
	timeout time.Duration
}

func New(usecase watchUseCase, timeout time.Duration) (*Handler, error) {
	if usecase == nil || timeout <= 0 {
		return nil, fmt.Errorf("watch usecase and positive send timeout are required")
	}
	return &Handler{usecase: usecase, timeout: timeout}, nil
}
func (h *Handler) Close() { h.usecase.Close() }

func (h *Handler) WatchTripPositions(request *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	id, err := convert.UUID(request.GetTripId(), "trip_id")
	if err != nil {
		return response.Error(err)
	}
	subscription, err := h.usecase.WatchTripPositions(stream.Context(), id)
	if err != nil {
		return streamError(err)
	}
	defer subscription.Close()
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	jobs := make(chan *tripv1.Position)
	results := make(chan error, 1)
	// Returning the RPC cancels the native transport context and unblocks Send.
	// At most one sender goroutine and one Send exist for this stream.
	go sendPositions(ctx, stream, jobs, results)
	for {
		if err := subscription.Err(); err != nil {
			return streamError(err)
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case position, open := <-subscription.Updates():
			if !open {
				return streamError(subscription.Err())
			}
			if err := h.send(ctx, jobs, results, subscription, convert.PositionToProto(position)); err != nil {
				return err
			}
		}
	}
}

func sendPositions(ctx context.Context, stream serverStream, jobs <-chan *tripv1.Position, results chan<- error) {
	defer func() {
		if value := recover(); value != nil {
			results <- response.Error(fmt.Errorf("position stream send panic: %v; stack: %s", value, debug.Stack()))
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case position := <-jobs:
			err := stream.Send(position)
			results <- err
			if err != nil {
				return
			}
		}
	}
}

func (h *Handler) send(ctx context.Context, jobs chan<- *tripv1.Position, results <-chan error, subscription domain.PositionStream, position *tripv1.Position) error {
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case jobs <- position:
	}
	timer := time.NewTimer(h.timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case err := <-results:
		return err
	case <-timer.C:
		return status.Error(codes.ResourceExhausted, "position stream send timeout")
	case <-subscription.Abort():
		return streamError(subscription.Err())
	}
}

func streamError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, domain.ErrPositionSubscriberSlow):
		return status.Error(codes.ResourceExhausted, "position subscriber is too slow")
	case errors.Is(err, domain.ErrPositionStreamStopped):
		return status.Error(codes.Unavailable, "position streams are stopping")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return response.Error(err)
	}
}
