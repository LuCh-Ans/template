package trip

import "errors"

var (
	ErrPositionSubscriberSlow = errors.New("position subscriber is too slow")
	ErrPositionStreamStopped  = errors.New("position streams are stopping")
)

// PositionStream carries committed updates; normal trip completion has a nil Err.
type PositionStream interface {
	Updates() <-chan Position
	Abort() <-chan struct{}
	Err() error
	Close()
}
