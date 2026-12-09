package create_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/trip/create"
	usecase "github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

func TestCreateTripSuccess(t *testing.T) {
	user, driver, id := uuid.New(), uuid.New(), uuid.New()
	started := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	input := usecase.CreateTripInput{UserID: user, DriverID: driver, Start: domain.Point{Latitude: 0, Longitude: 0}, End: domain.Point{Latitude: 59.9, Longitude: 30.3}, Price: 1 << 40}
	saved := domain.Trip{ID: id, UserID: user, DriverID: driver, Start: input.Start, End: input.End, Price: input.Price, Status: domain.StatusActive, StartedAt: started}
	uc := NewMocktripUseCase(gomock.NewController(t))
	uc.EXPECT().CreateTrip(t.Context(), input).Return(saved, true, nil)
	got, err := create.New(uc).CreateTrip(t.Context(), &tripv1.CreateTripRequest{UserId: user.String(), DriverId: driver.String(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3}, Price: input.Price})
	want := &tripv1.Trip{Id: id.String(), UserId: user.String(), DriverId: driver.String(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3}, Price: input.Price, Status: tripv1.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: timestamppb.New(started)}
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("response=%v, error=%v; want %v", got, err, want)
	}
}

func validRequest() *tripv1.CreateTripRequest {
	return &tripv1.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{}, Price: 1450}
}

func TestCreateTripRejectsMalformedRequest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*tripv1.CreateTripRequest)
	}{
		{"missing user", func(r *tripv1.CreateTripRequest) { r.UserId = "" }},
		{"bad user", func(r *tripv1.CreateTripRequest) { r.UserId = "bad" }},
		{"zero user", func(r *tripv1.CreateTripRequest) { r.UserId = uuid.Nil.String() }},
		{"missing driver", func(r *tripv1.CreateTripRequest) { r.DriverId = "" }},
		{"bad driver", func(r *tripv1.CreateTripRequest) { r.DriverId = "bad" }},
		{"missing start", func(r *tripv1.CreateTripRequest) { r.StartPoint = nil }},
		{"missing end", func(r *tripv1.CreateTripRequest) { r.EndPoint = nil }},
		{"nil request", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := validRequest()
			if tc.change == nil {
				request = nil
			} else {
				tc.change(request)
			}
			uc := NewMocktripUseCase(gomock.NewController(t))
			got, err := create.New(uc).CreateTrip(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v,error=%v", got, err)
			}
		})
	}
}

func TestCreateTripErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"validation", &domain.ValidationError{Field: "input", Message: "invalid"}, codes.InvalidArgument},
		{"not found", domain.ErrTripNotFound, codes.NotFound},
		{"completed", domain.ErrTripCompleted, codes.FailedPrecondition},
		{"busy", domain.ErrDriverBusy, codes.AlreadyExists},
		{"internal", errors.New("private database failure"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			uc := NewMocktripUseCase(gomock.NewController(t))
			uc.EXPECT().CreateTrip(t.Context(), gomock.Any()).Return(domain.Trip{}, false, fmt.Errorf("create: %w", tc.err))
			got, err := create.New(uc).CreateTrip(t.Context(), validRequest())
			if got != nil || status.Code(err) != tc.code {
				t.Fatalf("response=%v,error=%v,want %s", got, err, tc.code)
			}
		})
	}
}
