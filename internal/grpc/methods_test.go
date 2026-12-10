package grpcapi_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	grpcapi "github.com/LuCh-Ans/template/internal/grpc"
)

const methodTripID = "trip"

func TestServerRegistersAllTripMethods(t *testing.T) {
	ctrl := gomock.NewController(t)
	creator, getter, finisher := NewMocktripCreator(ctrl), NewMocktripGetter(ctrl), NewMocktripFinisher(ctrl)
	adder, lister := NewMockpositionAdder(ctrl), NewMockpositionLister(ctrl)
	watcher := NewMockpositionWatcher(ctrl)
	_, conn, _ := startServerWithHandlers(t, grpcapi.Handlers{Create: creator, Get: getter, Finish: finisher, AddPosition: adder, ListPositions: lister, WatchPositions: watcher}, testLogger())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := tripv1.NewTripServiceClient(conn)
	trip := &tripv1.Trip{Id: methodTripID, Price: 1 << 40}
	at := timestamppb.New(time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC))
	position := &tripv1.Position{Id: 1 << 40, TripId: methodTripID, RecordedAt: at}
	creator.EXPECT().CreateTrip(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
		if request.UserId != "user" || request.DriverId != "driver" || request.Price != trip.Price {
			t.Errorf("create request=%v", request)
		}
		return trip, nil
	})
	got, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: "user", DriverId: "driver", Price: trip.Price})
	if err != nil || !proto.Equal(got, trip) {
		t.Fatalf("create=%v,error=%v", got, err)
	}
	finisher.EXPECT().FinishTrip(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
		if request.TripId != methodTripID {
			t.Errorf("finish request=%v", request)
		}
		return trip, nil
	})
	got, err = client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: methodTripID})
	if err != nil || !proto.Equal(got, trip) {
		t.Fatalf("finish=%v,error=%v", got, err)
	}
	adder.EXPECT().AddPosition(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *tripv1.AddPositionRequest) (*tripv1.Position, error) {
		if request.TripId != methodTripID || !proto.Equal(request.RecordedAt, at) {
			t.Errorf("add request=%v", request)
		}
		return position, nil
	})
	saved, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: methodTripID, RecordedAt: at})
	if err != nil || !proto.Equal(saved, position) {
		t.Fatalf("add=%v,error=%v", saved, err)
	}
	positions := &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{position}}
	lister.EXPECT().ListPositions(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, request *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
		if request.TripId != methodTripID || request.Limit != 2 || !proto.Equal(request.From, at) || !proto.Equal(request.To, at) {
			t.Errorf("list request=%v", request)
		}
		return positions, nil
	})
	listed, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: methodTripID, From: at, To: at, Limit: 2})
	if err != nil || !proto.Equal(listed, positions) {
		t.Fatalf("list=%v,error=%v", listed, err)
	}
	watcher.EXPECT().WatchTripPositions(gomock.Any(), gomock.Any()).DoAndReturn(func(request *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
		if request.TripId != methodTripID {
			t.Error("wrong watch request")
		}
		return stream.Send(position)
	})
	watched, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: methodTripID})
	if err != nil {
		t.Fatal(err)
	}
	streamed, err := watched.Recv()
	if err != nil || !proto.Equal(streamed, position) {
		t.Fatalf("watch=%v,error=%v", streamed, err)
	}
	if _, err := watched.Recv(); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	getter.EXPECT().GetTrip(gomock.Any(), gomock.Any()).Return(trip, nil)
	got, err = client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: methodTripID})
	if err != nil || !proto.Equal(got, trip) {
		t.Fatalf("get=%v,error=%v", got, err)
	}
}

func TestServerRejectsMissingHandlers(t *testing.T) {
	if _, err := grpcapi.New(grpcapi.Handlers{}, testLogger()); err == nil {
		t.Fatal("incomplete service accepted")
	}
}
