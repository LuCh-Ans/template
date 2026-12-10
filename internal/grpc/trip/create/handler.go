package create

import (
	"context"

	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/response"
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
	"github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

type Handler struct{ usecase tripUseCase }

func New(usecase tripUseCase) *Handler { return &Handler{usecase: usecase} }

func (h *Handler) CreateTrip(ctx context.Context, request *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	input, err := fromProto(request)
	if err != nil {
		return nil, response.Error(err)
	}
	trip, _, err := h.usecase.CreateTrip(ctx, input)
	if err != nil {
		return nil, response.Error(err)
	}
	return convert.ToProto(trip), nil
}

func fromProto(request *tripv1.CreateTripRequest) (create.CreateTripInput, error) {
	var input create.CreateTripInput
	var err error
	if input.UserID, err = convert.UUID(request.GetUserId(), "user_id"); err != nil {
		return input, err
	}
	if input.DriverID, err = convert.UUID(request.GetDriverId(), "driver_id"); err != nil {
		return input, err
	}
	if input.Start, err = convert.Point(request.GetStartPoint(), "start_point"); err != nil {
		return input, err
	}
	if input.End, err = convert.Point(request.GetEndPoint(), "end_point"); err != nil {
		return input, err
	}
	input.Price = request.GetPrice()
	return input, nil
}
