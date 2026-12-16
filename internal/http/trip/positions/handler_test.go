package positions_test

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	api "github.com/LuCh-Ans/template/internal/generated"
	"github.com/LuCh-Ans/template/internal/http/response"
	action "github.com/LuCh-Ans/template/internal/http/trip/positions"
)

const validPositionBody = `{"coordinates":{"latitude":59.93,"longitude":30.3},"recorded_at":"2026-11-30T12:00:00Z"}`

func newHandler(t *testing.T) (*action.Handler, *MockpositionSaver, *MockpositionLister) {
	t.Helper()
	ctrl := gomock.NewController(t)
	saver, lister := NewMockpositionSaver(ctrl), NewMockpositionLister(ctrl)
	return action.New(saver, lister, response.New(slog.New(slog.DiscardHandler))), saver, lister
}

func assertProblem(t *testing.T, recorder *httptest.ResponseRecorder, path string, status int, code string) {
	t.Helper()
	if recorder.Code != status || recorder.Header().Get("Content-Type") != "application/problem+json" {
		t.Fatalf("HTTP %d, headers=%v, body=%s", recorder.Code, recorder.Header(), recorder.Body.String())
	}
	var got api.Problem
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Code != code || int(got.Status) != status || got.Instance == nil || *got.Instance != path {
		t.Fatalf("unexpected Problem: %+v", got)
	}
}

func TestCreatePosition(t *testing.T) {
	handler, saver, _ := newHandler(t)
	id := uuid.New()
	input := domain.Position{
		TripID: id, Coordinates: domain.Point{Latitude: 59.93, Longitude: 30.3},
		RecordedAt: time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC),
	}
	saved := input
	saved.ID = 42
	req := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+id.String()+"/positions", strings.NewReader(validPositionBody))
	saver.EXPECT().SavePosition(req.Context(), input).Return(saved, nil)
	recorder := httptest.NewRecorder()
	handler.Create(recorder, req, id)
	if recorder.Code != http.StatusCreated || recorder.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("HTTP %d: %s", recorder.Code, recorder.Body.String())
	}
	var got api.TripPosition
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Id != saved.ID || got.TripId != id || got.Coordinates.Latitude != input.Coordinates.Latitude ||
		got.Coordinates.Longitude != input.Coordinates.Longitude || !got.RecordedAt.Equal(input.RecordedAt) {
		t.Fatalf("unexpected saved position: %+v", got)
	}
}

func TestCreatePositionRejectsInvalidJSON(t *testing.T) {
	for _, tt := range []struct{ name, body string }{
		{"empty", ""},
		{"malformed", "{"},
		{"null", "null"},
		{"array", "[]"},
		{"missing coordinates", `{"recorded_at":"2026-11-30T12:00:00Z"}`},
		{"missing timestamp", `{"coordinates":{"latitude":1,"longitude":2}}`},
		{"missing latitude", `{"coordinates":{"longitude":2},"recorded_at":"2026-11-30T12:00:00Z"}`},
		{"missing longitude", `{"coordinates":{"latitude":1},"recorded_at":"2026-11-30T12:00:00Z"}`},
		{"null latitude", `{"coordinates":{"latitude":null,"longitude":2},"recorded_at":"2026-11-30T12:00:00Z"}`},
		{"bad timestamp", `{"coordinates":{"latitude":1,"longitude":2},"recorded_at":"yesterday"}`},
		{"unknown field", strings.TrimSuffix(validPositionBody, "}") + `,"extra":true}`},
		{"unknown coordinate", `{"coordinates":{"latitude":1,"longitude":2,"height":3},"recorded_at":"2026-11-30T12:00:00Z"}`},
		{"extra JSON", validPositionBody + " {}"},
		{"extra invalid data", validPositionBody + " trailing"},
		{"body too large", strings.Repeat(" ", 1<<20) + validPositionBody},
	} {
		t.Run(tt.name, func(t *testing.T) {
			handler, _, _ := newHandler(t) // Декодер должен отказать до вызова usecase.
			id := uuid.New()
			req := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+id.String()+"/positions", strings.NewReader(tt.body))
			recorder := httptest.NewRecorder()
			handler.Create(recorder, req, id)
			assertProblem(t, recorder, req.URL.Path, http.StatusBadRequest, "invalid_request")
		})
	}
}

func TestCreatePositionErrors(t *testing.T) {
	failure := errors.New("private repository details")
	for _, tt := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"invalid coordinates", &domain.ValidationError{Field: "coordinates.latitude", Message: "must be in range"}, 400, "invalid_request"},
		{"future timestamp", &domain.ValidationError{Field: "recorded_at", Message: "too far in future"}, 400, "invalid_request"},
		{"missing trip", domain.ErrTripNotFound, 404, "trip_not_found"},
		{"completed trip", domain.ErrTripCompleted, 409, "trip_completed"},
		{"internal failure", failure, 500, "internal_error"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			handler, saver, _ := newHandler(t)
			id := uuid.New()
			req := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+id.String()+"/positions", strings.NewReader(validPositionBody))
			saver.EXPECT().SavePosition(req.Context(), gomock.Any()).Return(domain.Position{}, tt.err)
			recorder := httptest.NewRecorder()
			handler.Create(recorder, req, id)
			assertProblem(t, recorder, req.URL.Path, tt.status, tt.code)
			if strings.Contains(recorder.Body.String(), failure.Error()) {
				t.Fatal("internal error details leaked into response")
			}
		})
	}
}

func TestListPositions(t *testing.T) {
	id := uuid.New()
	at := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	point := domain.Position{ID: 7, TripID: id, Coordinates: domain.Point{Latitude: 59.93, Longitude: 30.3}, RecordedAt: at}
	later := point
	later.ID, later.RecordedAt = 8, at.Add(time.Second)
	for _, tt := range []struct {
		name   string
		points []domain.Position
	}{
		{"nil route", nil},
		{"empty route", []domain.Position{}},
		{"ordered route", []domain.Position{point, later}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			handler, _, lister := newHandler(t)
			req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+id.String()+"/positions", nil)
			lister.EXPECT().ListPositions(req.Context(), id, domain.PositionFilter{}).Return(tt.points, nil)
			recorder := httptest.NewRecorder()
			handler.List(recorder, req, id)
			if recorder.Code != http.StatusOK || recorder.Header().Get("Content-Type") != "application/json" {
				t.Fatalf("HTTP %d: %s", recorder.Code, recorder.Body.String())
			}
			var got api.TripPositionsResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			want := make([]api.TripPosition, 0, len(tt.points))
			for _, p := range tt.points {
				want = append(want, api.TripPosition{
					Id: p.ID, TripId: p.TripID,
					Coordinates: api.Coordinates{Latitude: p.Coordinates.Latitude, Longitude: p.Coordinates.Longitude}, RecordedAt: p.RecordedAt,
				})
			}
			if got.Positions == nil || !reflect.DeepEqual(got.Positions, want) {
				t.Fatalf("positions=%+v, want %+v", got.Positions, want)
			}
		})
	}
}

func TestListPositionsErrors(t *testing.T) {
	failure := errors.New("private repository details")
	for _, tt := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"missing trip", domain.ErrTripNotFound, 404, "trip_not_found"},
		{"internal failure", failure, 500, "internal_error"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			handler, _, lister := newHandler(t)
			id := uuid.New()
			req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+id.String()+"/positions", nil)
			lister.EXPECT().ListPositions(req.Context(), id, domain.PositionFilter{}).Return(nil, tt.err)
			recorder := httptest.NewRecorder()
			handler.List(recorder, req, id)
			assertProblem(t, recorder, req.URL.Path, tt.status, tt.code)
			if strings.Contains(recorder.Body.String(), failure.Error()) {
				t.Fatal("internal error details leaked into response")
			}
		})
	}
}
