//go:build integration

package push

import (
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestGRPCPushServiceIntegration(t *testing.T) {
	address := os.Getenv("PUSH_GRPC_ADDR")
	if address == "" {
		t.Fatal("PUSH_GRPC_ADDR is required; start the lab 4 environment")
	}
	gateway, err := NewGRPC(address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gateway.Close)
	if err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New(), uuid.NewString()); err != nil {
		t.Fatal(err)
	}
}
