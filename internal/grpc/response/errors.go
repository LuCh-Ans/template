package response

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

// Error converts domain errors to safe gRPC responses.
func Error(err error) error {
	if err == nil {
		return nil
	}
	var validation *domain.ValidationError
	if errors.As(err, &validation) {
		return mapped(err, codes.InvalidArgument, validation.Error())
	}
	switch {
	case errors.Is(err, domain.ErrTripNotFound):
		return mapped(err, codes.NotFound, "trip not found")
	case errors.Is(err, domain.ErrTripCompleted):
		return mapped(err, codes.FailedPrecondition, "trip already completed")
	case errors.Is(err, domain.ErrDriverBusy):
		return mapped(err, codes.AlreadyExists, "driver already has an active trip")
	default:
		return mapped(err, codes.Internal, "internal server error")
	}
}

type mappedError struct {
	cause     error
	rpcStatus *status.Status
}

func mapped(cause error, code codes.Code, message string) error {
	return &mappedError{cause: cause, rpcStatus: status.New(code, message)}
}

// Error and GRPCStatus expose only the public response, including when wrapped.
func (e *mappedError) Error() string              { return e.rpcStatus.Err().Error() }
func (e *mappedError) GRPCStatus() *status.Status { return e.rpcStatus }
func (e *mappedError) Unwrap() error              { return e.cause }

// Cause is for server-side diagnostics; it must never be used as a client response.
func Cause(err error) error {
	var mapped *mappedError
	if errors.As(err, &mapped) {
		return mapped.cause
	}
	return err
}
