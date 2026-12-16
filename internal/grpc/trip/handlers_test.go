package trip_test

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
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
	"github.com/LuCh-Ans/template/internal/grpc/trip/create"
	"github.com/LuCh-Ans/template/internal/grpc/trip/finish"
	"github.com/LuCh-Ans/template/internal/grpc/trip/get"
	"github.com/LuCh-Ans/template/internal/grpc/trip/listpositions"
	createuc "github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

const invalidUUID = "bad"

func TestUnaryHandlers(t *testing.T) {
	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	at := time.Date(2026, 12, 9, 12, 0, 0, 123000, time.UTC)
	input := createuc.CreateTripInput{UserID: user, DriverID: driver, End: domain.Point{Latitude: 59.9, Longitude: 30.3}, Price: 1 << 40}
	trip := domain.Trip{ID: id, UserID: user, DriverID: driver, Start: input.Start, End: input.End, Price: input.Price, Status: domain.StatusActive, StartedAt: at}
	finished := trip
	finished.Status, finished.FinishedAt = domain.StatusCompleted, &at
	position := domain.Position{TripID: id, RecordedAt: at}
	saved := position
	saved.ID = 1 << 40
	filter := domain.PositionFilter{From: &at, To: &at, Limit: 2}
	for _, method := range []struct {
		name   string
		call   func(*MocktripUseCases) (proto.Message, error)
		expect func(*MocktripUseCases, error)
		want   proto.Message
	}{
		{"CreateTrip", func(uc *MocktripUseCases) (proto.Message, error) {
			return create.New(uc).CreateTrip(t.Context(), &tripv1.CreateTripRequest{UserId: user.String(), DriverId: driver.String(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3}, Price: input.Price})
		}, func(uc *MocktripUseCases, err error) {
			uc.EXPECT().CreateTrip(t.Context(), input).Return(trip, true, err)
		}, convert.ToProto(trip)},
		{
			"GetTrip", func(uc *MocktripUseCases) (proto.Message, error) {
				return get.New(uc).GetTrip(t.Context(), &tripv1.GetTripRequest{TripId: id.String()})
			},
			func(uc *MocktripUseCases, err error) { uc.EXPECT().GetTrip(t.Context(), id).Return(trip, err) }, convert.ToProto(trip),
		},
		{
			"FinishTrip", func(uc *MocktripUseCases) (proto.Message, error) {
				return finish.New(uc).FinishTrip(t.Context(), &tripv1.FinishTripRequest{TripId: id.String()})
			},
			func(uc *MocktripUseCases, err error) { uc.EXPECT().FinishTrip(t.Context(), id).Return(finished, err) }, convert.ToProto(finished),
		},
		{
			"AddPosition", func(uc *MocktripUseCases) (proto.Message, error) {
				return addposition.New(uc).AddPosition(t.Context(), &tripv1.AddPositionRequest{TripId: id.String(), Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(at)})
			},
			func(uc *MocktripUseCases, err error) {
				uc.EXPECT().SavePosition(t.Context(), position).Return(saved, err)
			}, convert.PositionToProto(saved),
		},
		{
			"ListPositions", func(uc *MocktripUseCases) (proto.Message, error) {
				return listpositions.New(uc).ListPositions(t.Context(), &tripv1.ListPositionsRequest{TripId: id.String(), From: timestamppb.New(at), To: timestamppb.New(at), Limit: 2})
			},
			func(uc *MocktripUseCases, err error) {
				uc.EXPECT().ListPositions(t.Context(), id, filter).Return([]domain.Position{saved}, err)
			}, &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{convert.PositionToProto(saved)}},
		},
	} {
		t.Run(method.name, func(t *testing.T) {
			for _, tc := range []struct {
				name string
				err  error
				code codes.Code
			}{
				{"success", nil, codes.OK},
				{"validation", &domain.ValidationError{Field: "input", Message: "invalid"}, codes.InvalidArgument},
				{"not found", domain.ErrTripNotFound, codes.NotFound},
				{"completed", domain.ErrTripCompleted, codes.FailedPrecondition},
				{"busy", domain.ErrDriverBusy, codes.AlreadyExists},
				{"internal", errors.New("private database failure"), codes.Internal},
			} {
				t.Run(tc.name, func(t *testing.T) {
					uc := NewMocktripUseCases(gomock.NewController(t))
					var cause error
					if tc.err != nil {
						cause = fmt.Errorf("usecase: %w", tc.err)
					}
					method.expect(uc, cause)
					got, err := method.call(uc)
					if status.Code(err) != tc.code {
						t.Fatalf("error=%v,want %s", err, tc.code)
					}
					if tc.err != nil {
						if got != nil && got.ProtoReflect().IsValid() {
							t.Fatalf("error response=%v,want nil", got)
						}
					} else if !proto.Equal(got, method.want) {
						t.Fatalf("response=%v,want %v", got, method.want)
					}
				})
			}
		})
	}
}

func TestListPositionsEmpty(t *testing.T) {
	id := uuid.New()
	uc := NewMocktripUseCases(gomock.NewController(t))
	uc.EXPECT().ListPositions(t.Context(), id, domain.PositionFilter{}).Return(nil, nil)
	got, err := listpositions.New(uc).ListPositions(t.Context(), &tripv1.ListPositionsRequest{TripId: id.String()})
	if err != nil || got.GetPositions() == nil || len(got.Positions) != 0 {
		t.Fatalf("response=%v,error=%v", got, err)
	}
}

func createRequest() *tripv1.CreateTripRequest {
	return &tripv1.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{}, Price: 1450}
}

func TestCreateTripRejectsMalformedRequest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*tripv1.CreateTripRequest)
	}{
		{"missing user", func(r *tripv1.CreateTripRequest) { r.UserId = "" }},
		{"bad user", func(r *tripv1.CreateTripRequest) { r.UserId = invalidUUID }},
		{"zero user", func(r *tripv1.CreateTripRequest) { r.UserId = uuid.Nil.String() }},
		{"missing driver", func(r *tripv1.CreateTripRequest) { r.DriverId = "" }},
		{"bad driver", func(r *tripv1.CreateTripRequest) { r.DriverId = invalidUUID }},
		{"missing start", func(r *tripv1.CreateTripRequest) { r.StartPoint = nil }},
		{"missing end", func(r *tripv1.CreateTripRequest) { r.EndPoint = nil }},
		{"nil request", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := createRequest()
			if tc.change == nil {
				request = nil
			} else {
				tc.change(request)
			}
			uc := NewMocktripUseCases(gomock.NewController(t))
			got, err := create.New(uc).CreateTrip(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v,error=%v", got, err)
			}
		})
	}
}

func TestGetTripRejectsInvalidRequest(t *testing.T) {
	for _, request := range []*tripv1.GetTripRequest{
		nil, {}, {TripId: "broken"}, {TripId: uuid.Nil.String()},
	} {
		t.Run(fmt.Sprint(request), func(t *testing.T) {
			usecase := NewMocktripUseCases(gomock.NewController(t))
			got, err := get.New(usecase).GetTrip(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v, error=%v", got, err)
			}
		})
	}
}

func TestFinishTripInvalidRequest(t *testing.T) {
	for _, request := range []*tripv1.FinishTripRequest{nil, {}, {TripId: invalidUUID}, {TripId: uuid.Nil.String()}} {
		t.Run(fmt.Sprint(request), func(t *testing.T) {
			uc := NewMocktripUseCases(gomock.NewController(t))
			got, err := finish.New(uc).FinishTrip(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v,error=%v", got, err)
			}
		})
	}
}

func addpositionRequest() *tripv1.AddPositionRequest {
	return &tripv1.AddPositionRequest{TripId: uuid.NewString(), Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.Now()}
}

func TestAddPositionInaddpositionRequest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*tripv1.AddPositionRequest)
	}{
		{"nil request", nil},
		{"bad trip", func(r *tripv1.AddPositionRequest) { r.TripId = invalidUUID }},
		{"zero trip", func(r *tripv1.AddPositionRequest) { r.TripId = uuid.Nil.String() }},
		{"missing coordinates", func(r *tripv1.AddPositionRequest) { r.Coordinates = nil }},
		{"missing time", func(r *tripv1.AddPositionRequest) { r.RecordedAt = nil }},
		{"time out of range", func(r *tripv1.AddPositionRequest) { r.RecordedAt = &timestamppb.Timestamp{Seconds: 253402300800} }},
		{"negative nanos", func(r *tripv1.AddPositionRequest) { r.RecordedAt = &timestamppb.Timestamp{Nanos: -1} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := addpositionRequest()
			if tc.change == nil {
				request = nil
			} else {
				tc.change(request)
			}
			uc := NewMocktripUseCases(gomock.NewController(t))
			got, err := addposition.New(uc).AddPosition(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v,error=%v", got, err)
			}
		})
	}
}

func TestListPositionsInvalidRequest(t *testing.T) {
	for _, request := range []*tripv1.ListPositionsRequest{
		nil,
		{},
		{TripId: invalidUUID},
		{TripId: uuid.Nil.String()},
		{TripId: uuid.NewString(), From: &timestamppb.Timestamp{Nanos: -1}},
		{TripId: uuid.NewString(), To: &timestamppb.Timestamp{Seconds: 253402300800}},
	} {
		t.Run(fmt.Sprint(request), func(t *testing.T) {
			uc := NewMocktripUseCases(gomock.NewController(t))
			got, err := listpositions.New(uc).ListPositions(t.Context(), request)
			if got != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("response=%v,error=%v", got, err)
			}
		})
	}
}
