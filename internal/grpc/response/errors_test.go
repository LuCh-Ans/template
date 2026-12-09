package response_test

import (
	"errors"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/grpc/response"
)

func TestError(t *testing.T) {
	validation := &domain.ValidationError{Field: "price", Message: "must be non-negative"}
	for _, tc := range []struct {
		name    string
		err     error
		code    codes.Code
		message string
	}{
		{"success", nil, codes.OK, ""},
		{"validation", validation, codes.InvalidArgument, validation.Error()},
		{"not found", domain.ErrTripNotFound, codes.NotFound, "trip not found"},
		{"completed", domain.ErrTripCompleted, codes.FailedPrecondition, "trip already completed"},
		{"busy", domain.ErrDriverBusy, codes.AlreadyExists, "driver already has an active trip"},
		{"internal", errors.New("database password=secret; SELECT * FROM trips"), codes.Internal, "internal server error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(t *testing.T, input error) {
				t.Helper()
				got := response.Error(input)
				if status.Code(got) != tc.code {
					t.Fatalf("error=%v, want code %s", got, tc.code)
				}
				if input == nil {
					if got != nil {
						t.Fatalf("error=%v, want nil", got)
					}
					return
				}
				if message := status.Convert(got).Message(); message != tc.message {
					t.Fatalf("message=%q, want %q", message, tc.message)
				}
			}
			check(t, tc.err)
			if tc.err != nil {
				t.Run("wrapped", func(t *testing.T) { check(t, fmt.Errorf("usecase: %w", tc.err)) })
			}
		})
	}
}
