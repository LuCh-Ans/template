package trip_test

import (
	"errors"
	"testing"
	"time"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
)

func TestPositionFilterValidation(t *testing.T) {
	from := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	for _, tc := range []struct {
		name   string
		filter domain.PositionFilter
		field  string
	}{
		{"unbounded", domain.PositionFilter{}, ""},
		{"from only", domain.PositionFilter{From: &from}, ""},
		{"to only", domain.PositionFilter{To: &to}, ""},
		{"range", domain.PositionFilter{From: &from, To: &to, Limit: 10}, ""},
		{"same instant", domain.PositionFilter{From: &from, To: &from}, ""},
		{"reversed", domain.PositionFilter{From: &to, To: &from}, "from"},
		{"negative limit", domain.PositionFilter{Limit: -1}, "limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.filter.Validate()
			if tc.field == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var validation *domain.ValidationError
			if !errors.As(err, &validation) || validation.Field != tc.field {
				t.Fatalf("error=%v, want field %s", err, tc.field)
			}
		})
	}
}
