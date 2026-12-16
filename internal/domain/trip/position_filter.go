package trip

import "time"

// PositionFilter selects an inclusive time interval; a zero limit means all points.
type PositionFilter struct {
	From  *time.Time
	To    *time.Time
	Limit int
}

func (f PositionFilter) Validate() error {
	if f.Limit < 0 {
		return &ValidationError{Field: "limit", Message: "must be >= 0"}
	}
	if f.From != nil && f.To != nil && f.From.After(*f.To) {
		return &ValidationError{Field: "from", Message: "must not be after to"}
	}
	return nil
}
