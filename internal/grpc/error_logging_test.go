package grpcapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	tripv1 "github.com/LuCh-Ans/template/internal/generated/trip/v1"
	"github.com/LuCh-Ans/template/internal/grpc/response"
	"github.com/LuCh-Ans/template/internal/infra/telemetry"
)

type lockedLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedLogBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func TestServerLogsOriginalErrorButReturnsSafeStatus(t *testing.T) {
	getter := NewMocktripGetter(gomock.NewController(t))
	failure := errors.New("database connection refused")
	original := fmt.Errorf("get trip: %w", failure)
	getter.EXPECT().GetTrip(gomock.Any(), gomock.Any()).Return(nil, response.Error(original))
	var logs lockedLogBuffer
	_, conn, _ := startServer(t, getter, telemetry.NewLogger(&logs, slog.LevelInfo, "trip-service"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{TripId: "error-trip"})
	if status.Code(err) != codes.Internal || status.Convert(err).Message() != "internal server error" {
		t.Fatalf("client error=%v", err)
	}
	var handled, errorsLogged int
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		if record["level"] == "ERROR" {
			errorsLogged++
		}
		if record["msg"] != "grpc request handled" {
			continue
		}
		handled++
		if record["level"] != "ERROR" || record["error"] != original.Error() || record["rpc.grpc.status_code"] != "Internal" {
			t.Fatalf("request log=%v", record)
		}
	}
	if handled != 1 || errorsLogged != 1 {
		t.Fatalf("handled=%d,error logs=%d; logs=%s", handled, errorsLogged, logs.String())
	}
}
