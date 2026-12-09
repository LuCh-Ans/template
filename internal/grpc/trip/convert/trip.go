package convert

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
)

func ToProto(trip domain.Trip) *tripv1.Trip {
	status := tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch trip.Status {
	case domain.StatusActive:
		status = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domain.StatusCompleted:
		status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &tripv1.Trip{
		Id: trip.ID.String(), UserId: trip.UserID.String(), DriverId: trip.DriverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: trip.Start.Latitude, Longitude: trip.Start.Longitude},
		EndPoint:   &tripv1.Coordinates{Latitude: trip.End.Latitude, Longitude: trip.End.Longitude},
		Price:      trip.Price, Status: status, StartedAt: timestamp(trip.StartedAt),
		FinishedAt: optionalTimestamp(trip.FinishedAt), LastPositionAt: optionalTimestamp(trip.LastPositionAt),
	}
}

func timestamp(at time.Time) *timestamppb.Timestamp {
	if at.IsZero() {
		return nil
	}
	return timestamppb.New(at)
}

func optionalTimestamp(at *time.Time) *timestamppb.Timestamp {
	if at == nil {
		return nil
	}
	return timestamp(*at)
}
