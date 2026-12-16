package convert

import (
	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
)

func PositionToProto(position domain.Position) *tripv1.Position {
	return &tripv1.Position{
		Id: position.ID, TripId: position.TripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: position.Coordinates.Latitude, Longitude: position.Coordinates.Longitude},
		RecordedAt:  timestamp(position.RecordedAt),
	}
}
