package listpositions_test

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
	"github.com/LuCh-Ans/template/internal/grpc/trip/listpositions"
)

func TestListPositionsSuccess(t *testing.T) {
	id := uuid.New()
	from := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	filter := domain.PositionFilter{From: &from, To: &to, Limit: 2}
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty=%v", empty), func(t *testing.T) {
			uc := NewMockpositionUseCase(gomock.NewController(t))
			var points []domain.Position
			want := &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{}}
			if !empty {
				points = []domain.Position{{ID: 2, TripID: id, RecordedAt: from}, {ID: 3, TripID: id, RecordedAt: to}}
				want.Positions = []*tripv1.Position{
					{Id: 2, TripId: id.String(), Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(from)},
					{Id: 3, TripId: id.String(), Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(to)},
				}
			}
			uc.EXPECT().ListPositionsFiltered(t.Context(), id, filter).Return(points, nil)
			got, err := listpositions.New(uc).ListPositions(t.Context(), &tripv1.ListPositionsRequest{TripId: id.String(), From: timestamppb.New(from), To: timestamppb.New(to), Limit: 2})
			if err != nil || !proto.Equal(got, want) || got.Positions == nil {
				t.Fatalf("response=%v,error=%v,want %v", got, err, want)
			}
		})
	}
}

func TestListPositionsInvalidRequest(t *testing.T) {
	for _, request := range []*tripv1.ListPositionsRequest{
		nil,
		{},
		{TripId: "bad"},
		{TripId: uuid.Nil.String()},
		{TripId: uuid.NewString(), From: &timestamppb.Timestamp{Nanos: -1}},
		{TripId: uuid.NewString(), To: &timestamppb.Timestamp{Seconds: 253402300800}},
	} {
		t.Run(fmt.Sprint(request), func(t *testing.T) {
			uc := NewMockpositionUseCase(gomock.NewController(t))
			got, err := listpositions.New(uc).ListPositions(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v,error=%v", got, err)
			}
		})
	}
}

func TestListPositionsErrors(t *testing.T) {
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
			id := uuid.New()
			uc := NewMockpositionUseCase(gomock.NewController(t))
			uc.EXPECT().ListPositionsFiltered(t.Context(), id, domain.PositionFilter{}).Return(nil, fmt.Errorf("list: %w", tc.err))
			got, err := listpositions.New(uc).ListPositions(t.Context(), &tripv1.ListPositionsRequest{TripId: id.String()})
			if got != nil || status.Code(err) != tc.code {
				t.Fatalf("response=%v,error=%v,want %s", got, err, tc.code)
			}
		})
	}
}
