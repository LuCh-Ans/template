package get_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/trip/get"
)

func TestGetTrip(t *testing.T) {
	id := uuid.New()
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"success", nil, codes.OK},
		{"validation", &domain.ValidationError{Field: "trip_id", Message: "invalid"}, codes.InvalidArgument},
		{"not found", domain.ErrTripNotFound, codes.NotFound},
		{"completed", domain.ErrTripCompleted, codes.FailedPrecondition},
		{"busy", domain.ErrDriverBusy, codes.AlreadyExists},
		{"internal", fmt.Errorf("database failure"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			usecase := NewMocktripUseCase(gomock.NewController(t))
			trip := domain.Trip{ID: id, Price: 1450, Status: domain.StatusActive, StartedAt: time.Now().UTC()}
			usecase.EXPECT().GetTrip(t.Context(), id).Return(trip, tc.err)
			got, err := get.New(usecase).GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: id.String()})
			if status.Code(err) != tc.code {
				t.Fatalf("error=%v, want %s", err, tc.code)
			}
			if tc.err != nil {
				if got != nil {
					t.Fatalf("response=%v, want nil", got)
				}
				return
			}
			if got == nil || got.Id != id.String() || got.Price != trip.Price || !got.StartedAt.AsTime().Equal(trip.StartedAt) {
				t.Fatalf("unexpected response: %v", got)
			}
		})
	}
}

func TestGetTripRejectsInvalidRequest(t *testing.T) {
	for _, request := range []*tripv1.GetTripRequest{
		nil, {}, {TripId: "broken"}, {TripId: uuid.Nil.String()},
	} {
		t.Run(fmt.Sprint(request), func(t *testing.T) {
			usecase := NewMocktripUseCase(gomock.NewController(t))
			got, err := get.New(usecase).GetTrip(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v, error=%v", got, err)
			}
		})
	}
}
