package addposition

import (
	"context"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/response"
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
)

type Handler struct{ usecase positionUseCase }

func New(usecase positionUseCase) *Handler { return &Handler{usecase: usecase} }

func (h *Handler) AddPosition(ctx context.Context, request *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	position, err := fromProto(request)
	if err != nil {
		return nil, response.Error(err)
	}
	saved, err := h.usecase.SavePosition(ctx, position)
	if err != nil {
		return nil, response.Error(err)
	}
	return convert.PositionToProto(saved), nil
}

func fromProto(request *tripv1.AddPositionRequest) (domain.Position, error) {
	var position domain.Position
	var err error
	if position.TripID, err = convert.UUID(request.GetTripId(), "trip_id"); err != nil {
		return position, err
	}
	if position.Coordinates, err = convert.Point(request.GetCoordinates(), "coordinates"); err != nil {
		return position, err
	}
	if position.RecordedAt, err = convert.RequiredTime(request.GetRecordedAt(), "recorded_at"); err != nil {
		return position, err
	}
	return position, nil
}
