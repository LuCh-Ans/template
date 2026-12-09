package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
)

func UUID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, &domain.ValidationError{Field: field, Message: "must be a non-zero UUID"}
	}
	return id, nil
}

func Point(value *tripv1.Coordinates, field string) (domain.Point, error) {
	if value == nil {
		return domain.Point{}, &domain.ValidationError{Field: field, Message: "is required"}
	}
	return domain.Point{Latitude: value.Latitude, Longitude: value.Longitude}, nil
}

func RequiredTime(value *timestamppb.Timestamp, field string) (time.Time, error) {
	if value == nil {
		return time.Time{}, &domain.ValidationError{Field: field, Message: "is required"}
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, &domain.ValidationError{Field: field, Message: "must be a valid protobuf timestamp"}
	}
	return value.AsTime(), nil
}

func OptionalTime(value *timestamppb.Timestamp, field string) (*time.Time, error) {
	if value == nil {
		return nil, nil
	}
	at, err := RequiredTime(value, field)
	if err != nil {
		return nil, err
	}
	return &at, nil
}
