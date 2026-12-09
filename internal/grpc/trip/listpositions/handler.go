package listpositions

import (
	"context"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/response"
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
)

type Handler struct{ usecase positionUseCase }

func New(usecase positionUseCase) *Handler { return &Handler{usecase: usecase} }

func (h *Handler) ListPositions(ctx context.Context, request *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.UUID(request.GetTripId(), "trip_id")
	if err != nil {
		return nil, response.Error(err)
	}
	filter, err := fromProto(request)
	if err != nil {
		return nil, response.Error(err)
	}
	positions, err := h.usecase.ListPositionsFiltered(ctx, id, filter)
	if err != nil {
		return nil, response.Error(err)
	}
	result := &tripv1.ListPositionsResponse{Positions: make([]*tripv1.Position, 0, len(positions))}
	for _, position := range positions {
		result.Positions = append(result.Positions, convert.PositionToProto(position))
	}
	return result, nil
}

func fromProto(request *tripv1.ListPositionsRequest) (domain.PositionFilter, error) {
	filter := domain.PositionFilter{Limit: int(request.GetLimit())}
	var err error
	if filter.From, err = convert.OptionalTime(request.GetFrom(), "from"); err != nil {
		return filter, err
	}
	if filter.To, err = convert.OptionalTime(request.GetTo(), "to"); err != nil {
		return filter, err
	}
	return filter, nil
}
