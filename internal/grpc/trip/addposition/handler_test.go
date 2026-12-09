package addposition_test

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
	"github.com/LuCh-Ans/template/internal/grpc/trip/addposition"
)

func TestAddPositionSuccess(t *testing.T) {
	id := uuid.New()
	at := time.Date(2026, 12, 9, 12, 0, 0, 123000, time.UTC)
	input := domain.Position{TripID: id, Coordinates: domain.Point{Latitude: 0, Longitude: 0}, RecordedAt: at}
	saved := input
	saved.ID = 1 << 40
	uc := NewMockpositionUseCase(gomock.NewController(t))
	uc.EXPECT().SavePosition(t.Context(), input).Return(saved, nil)
	got, err := addposition.New(uc).AddPosition(t.Context(), &tripv1.AddPositionRequest{TripId: id.String(), Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(at)})
	want := &tripv1.Position{Id: saved.ID, TripId: id.String(), Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(at)}
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("response=%v,error=%v,want %v", got, err, want)
	}
}

func validRequest() *tripv1.AddPositionRequest {
	return &tripv1.AddPositionRequest{TripId: uuid.NewString(), Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.Now()}
}

func TestAddPositionInvalidRequest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*tripv1.AddPositionRequest)
	}{
		{"nil request", nil},
		{"bad trip", func(r *tripv1.AddPositionRequest) { r.TripId = "bad" }},
		{"zero trip", func(r *tripv1.AddPositionRequest) { r.TripId = uuid.Nil.String() }},
		{"missing coordinates", func(r *tripv1.AddPositionRequest) { r.Coordinates = nil }},
		{"missing time", func(r *tripv1.AddPositionRequest) { r.RecordedAt = nil }},
		{"time out of range", func(r *tripv1.AddPositionRequest) { r.RecordedAt = &timestamppb.Timestamp{Seconds: 253402300800} }},
		{"negative nanos", func(r *tripv1.AddPositionRequest) { r.RecordedAt = &timestamppb.Timestamp{Nanos: -1} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := validRequest()
			if tc.change == nil {
				request = nil
			} else {
				tc.change(request)
			}
			uc := NewMockpositionUseCase(gomock.NewController(t))
			got, err := addposition.New(uc).AddPosition(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v,error=%v", got, err)
			}
		})
	}
}

func TestAddPositionErrors(t *testing.T) {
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
			uc := NewMockpositionUseCase(gomock.NewController(t))
			uc.EXPECT().SavePosition(t.Context(), gomock.Any()).Return(domain.Position{}, fmt.Errorf("save: %w", tc.err))
			got, err := addposition.New(uc).AddPosition(t.Context(), validRequest())
			if got != nil || status.Code(err) != tc.code {
				t.Fatalf("response=%v,error=%v,want %s", got, err, tc.code)
			}
		})
	}
}
