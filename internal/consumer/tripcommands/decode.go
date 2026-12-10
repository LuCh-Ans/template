package tripcommands

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

type (
	pointPayload struct {
		Latitude  *float64 `json:"latitude"`
		Longitude *float64 `json:"longitude"`
	}
	commandPayload struct {
		CommandID uuid.UUID     `json:"command_id"`
		UserID    uuid.UUID     `json:"user_id"`
		DriverID  uuid.UUID     `json:"driver_id"`
		Start     *pointPayload `json:"start_point"`
		End       *pointPayload `json:"end_point"`
		Price     *int64        `json:"price"`
		IssuedAt  time.Time     `json:"issued_at"`
	}
)

func decode(value []byte) (create.CreateTripInput, error) {
	var payload commandPayload
	if err := json.Unmarshal(value, &payload); err != nil {
		return create.CreateTripInput{}, fmt.Errorf("decode create trip command: %w", err)
	}
	if payload.CommandID == uuid.Nil || payload.UserID == uuid.Nil || payload.DriverID == uuid.Nil || payload.IssuedAt.IsZero() || payload.Price == nil || payload.Start == nil || payload.End == nil {
		return create.CreateTripInput{}, fmt.Errorf("command identifiers, points, price and issued_at are required")
	}
	if payload.Start.Latitude == nil || payload.Start.Longitude == nil || payload.End.Latitude == nil || payload.End.Longitude == nil {
		return create.CreateTripInput{}, fmt.Errorf("point latitude and longitude are required")
	}
	_, offset := payload.IssuedAt.Zone()
	if offset != 0 {
		return create.CreateTripInput{}, fmt.Errorf("issued_at must be UTC")
	}
	return create.CreateTripInput{CommandID: &payload.CommandID, UserID: payload.UserID, DriverID: payload.DriverID, Start: domain.Point{Latitude: *payload.Start.Latitude, Longitude: *payload.Start.Longitude}, End: domain.Point{Latitude: *payload.End.Latitude, Longitude: *payload.End.Longitude}, Price: *payload.Price}, nil
}
