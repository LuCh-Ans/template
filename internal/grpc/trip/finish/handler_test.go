package finish_test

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
	"github.com/LuCh-Ans/template/internal/grpc/trip/finish"
)

func TestFinishTripSuccess(t *testing.T) {
	id := uuid.New()
	finished := time.Date(2026, 12, 9, 13, 0, 0, 0, time.UTC)
	uc := NewMocktripUseCase(gomock.NewController(t))
	uc.EXPECT().FinishTrip(t.Context(), id).Return(domain.Trip{ID: id, Status: domain.StatusCompleted, FinishedAt: &finished}, nil)
	got, err := finish.New(uc).FinishTrip(t.Context(), &tripv1.FinishTripRequest{TripId: id.String()})
	want := &tripv1.Trip{Id: id.String(), UserId: uuid.Nil.String(), DriverId: uuid.Nil.String(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{}, Status: tripv1.TripStatus_TRIP_STATUS_COMPLETED, FinishedAt: timestamppb.New(finished)}
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("response=%v,error=%v,want %v", got, err, want)
	}
}

func TestFinishTripInvalidRequest(t *testing.T) {
	for _, request := range []*tripv1.FinishTripRequest{nil, {}, {TripId: "bad"}, {TripId: uuid.Nil.String()}} {
		t.Run(fmt.Sprint(request), func(t *testing.T) {
			uc := NewMocktripUseCase(gomock.NewController(t))
			got, err := finish.New(uc).FinishTrip(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v,error=%v", got, err)
			}
		})
	}
}

func TestFinishTripErrors(t *testing.T) {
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
			id := uuid.New()
			uc.EXPECT().FinishTrip(t.Context(), id).Return(domain.Trip{}, fmt.Errorf("finish: %w", tc.err))
			got, err := finish.New(uc).FinishTrip(t.Context(), &tripv1.FinishTripRequest{TripId: id.String()})
			if got != nil || status.Code(err) != tc.code {
				t.Fatalf("response=%v,error=%v,want %s", got, err, tc.code)
			}
		})
	}
}
