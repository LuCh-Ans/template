package convert_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/trip/convert"
)

func TestUUID(t *testing.T) {
	id := uuid.New()
	got, err := convert.UUID(id.String(), "trip_id")
	if got != id || err != nil {
		t.Fatalf("id=%v, error=%v", got, err)
	}
	for _, value := range []string{"", "broken", uuid.Nil.String()} {
		_, err := convert.UUID(value, "trip_id")
		assertValidationField(t, err, "trip_id")
	}
}

func assertValidationField(t *testing.T, err error, field string) {
	t.Helper()
	var validation *domain.ValidationError
	if !errors.As(err, &validation) || validation.Field != field {
		t.Fatalf("error=%v, want validation for %s", err, field)
	}
}

func TestPoint(t *testing.T) {
	_, err := convert.Point(nil, "coordinates")
	assertValidationField(t, err, "coordinates")
	for _, value := range []*tripv1.Coordinates{{}, {Latitude: 59.9, Longitude: 30.3}} {
		got, err := convert.Point(value, "coordinates")
		if err != nil || got.Latitude != value.Latitude || got.Longitude != value.Longitude {
			t.Fatalf("point=%v,error=%v", got, err)
		}
	}
}

func TestTimeConversions(t *testing.T) {
	if got, err := convert.OptionalTime(nil, "from"); got != nil || err != nil {
		t.Fatalf("optional nil=%v,error=%v", got, err)
	}
	_, err := convert.RequiredTime(nil, "recorded_at")
	assertValidationField(t, err, "recorded_at")
	for _, at := range []time.Time{
		{}, time.Unix(0, 0).UTC(), time.Date(2026, 12, 9, 12, 0, 0, 123456789, time.FixedZone("local", 3*60*60)),
	} {
		value := timestamppb.New(at)
		got, err := convert.RequiredTime(value, "recorded_at")
		if err != nil || !got.Equal(at) || got.Location() != time.UTC {
			t.Fatalf("time=%v,error=%v,want %v", got, err, at)
		}
		optional, err := convert.OptionalTime(value, "from")
		if err != nil || optional == nil || !optional.Equal(at) {
			t.Fatalf("optional=%v,error=%v", optional, err)
		}
	}
	for _, invalid := range []*timestamppb.Timestamp{{Seconds: 253402300800}, {Nanos: -1}, {Nanos: 1000000000}} {
		_, err := convert.RequiredTime(invalid, "recorded_at")
		assertValidationField(t, err, "recorded_at")
		_, err = convert.OptionalTime(invalid, "from")
		assertValidationField(t, err, "from")
	}
}

func TestPositionToProto(t *testing.T) {
	id := uuid.New()
	at := time.Date(2026, 12, 9, 12, 0, 0, 123000, time.UTC)
	got := convert.PositionToProto(domain.Position{ID: 1 << 40, TripID: id, Coordinates: domain.Point{Latitude: 59.9, Longitude: 30.3}, RecordedAt: at})
	want := &tripv1.Position{Id: 1 << 40, TripId: id.String(), Coordinates: &tripv1.Coordinates{Latitude: 59.9, Longitude: 30.3}, RecordedAt: timestamppb.New(at)}
	if !proto.Equal(got, want) {
		t.Fatalf("position=%v,want %v", got, want)
	}
	if got := convert.PositionToProto(domain.Position{}); got.RecordedAt != nil {
		t.Fatalf("zero time=%v", got.RecordedAt)
	}
}
