package push

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"google.golang.org/grpc/status"
)

// TransportError сохраняет причину сетевой ошибки или ошибки чтения ответа.
type TransportError struct{ Err error }

func (e *TransportError) Error() string { return fmt.Sprintf("push transport failed: %v", e.Err) }

func (e *TransportError) Unwrap() error { return e.Err }

// StatusError означает, что сервер ответил, но команда не была принята.
type StatusError struct{ StatusCode int }

func (e *StatusError) Error() string {
	return fmt.Sprintf("push service returned HTTP %d", e.StatusCode)
}

// RPCError preserves the gRPC code and cause without changing the pool contract.
type RPCError struct {
	Err        error
	contextErr error
}

func (e *RPCError) GRPCStatus() *status.Status {
	if _, ok := status.FromError(e.Err); ok {
		return status.Convert(e.Err)
	}
	if errors.Is(e.Err, context.Canceled) || errors.Is(e.Err, context.DeadlineExceeded) {
		return status.FromContextError(e.Err)
	}
	return status.Convert(e.Err)
}

func (e *RPCError) Error() string {
	return fmt.Sprintf("push service returned gRPC %s: %v", e.GRPCStatus().Code(), e.Err)
}

func (e *RPCError) Unwrap() []error {
	if e.contextErr == nil {
		return []error{e.Err}
	}
	return []error{e.Err, e.contextErr}
}

// The existing worker log gets a structured code, without a second gateway log.
func (e *RPCError) LogValue() slog.Value {
	return slog.GroupValue(slog.String("rpc.grpc.status_code", e.GRPCStatus().Code().String()), slog.String("message", e.Err.Error()))
}
