package get

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/response"
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
)

type Handler struct {
	usecase tripUseCase
}

func New(usecase tripUseCase) *Handler {
	return &Handler{usecase: usecase}
}

func (h *Handler) GetTrip(ctx context.Context, request *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	id, err := uuid.Parse(request.GetTripId())
	if err != nil || id == uuid.Nil {
		return nil, response.Error(&domain.ValidationError{Field: "trip_id", Message: "must be a non-zero UUID"})
	}
	trip, err := h.usecase.GetTrip(ctx, id)
	if err != nil {
		return nil, response.Error(err)
	}
	return convert.ToProto(trip), nil
}
