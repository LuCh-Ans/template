package convert_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
)

func TestToProto(t *testing.T) {
	started := time.Date(2026, 12, 9, 12, 0, 0, 123000, time.FixedZone("local", 3*60*60))
	finished, position := started.Add(time.Hour), started.Add(time.Minute)
	trip := domain.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		Start: domain.Point{Latitude: 59.9, Longitude: 30.3}, End: domain.Point{Latitude: 60, Longitude: 31},
		Price: 1 << 40, Status: domain.StatusCompleted, StartedAt: started,
		FinishedAt: &finished, LastPositionAt: &position,
	}
	want := &tripv1.Trip{
		Id: trip.ID.String(), UserId: trip.UserID.String(), DriverId: trip.DriverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3}, EndPoint: &tripv1.Coordinates{Latitude: 60, Longitude: 31},
		Price: trip.Price, Status: tripv1.TripStatus_TRIP_STATUS_COMPLETED,
		StartedAt: timestamppb.New(started), FinishedAt: timestamppb.New(finished), LastPositionAt: timestamppb.New(position),
	}
	if got := convert.ToProto(trip); !proto.Equal(got, want) {
		t.Fatalf("response=%v, want %v", got, want)
	}
}

func TestToProtoMissingTimesAndStatus(t *testing.T) {
	zero := time.Time{}
	for _, tc := range []struct {
		name   string
		status domain.TripStatus
		at     *time.Time
		want   tripv1.TripStatus
	}{
		{"active nil", domain.StatusActive, nil, tripv1.TripStatus_TRIP_STATUS_ACTIVE},
		{"unknown zero", "unknown", &zero, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := convert.ToProto(domain.Trip{Status: tc.status, FinishedAt: tc.at, LastPositionAt: tc.at})
			if got.Status != tc.want || got.StartedAt != nil || got.FinishedAt != nil || got.LastPositionAt != nil {
				t.Fatalf("unexpected conversion: %v", got)
			}
		})
	}
}
