package finish

import (
	"context"

	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/response"
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
)

type Handler struct{ usecase tripUseCase }

func New(usecase tripUseCase) *Handler { return &Handler{usecase: usecase} }

func (h *Handler) FinishTrip(ctx context.Context, request *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := convert.UUID(request.GetTripId(), "trip_id")
	if err != nil {
		return nil, response.Error(err)
	}
	trip, err := h.usecase.FinishTrip(ctx, id)
	if err != nil {
		return nil, response.Error(err)
	}
	return convert.ToProto(trip), nil
}
