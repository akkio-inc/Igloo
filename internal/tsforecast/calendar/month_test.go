package calendar

import (
	"testing"
	"time"
)

func TestCalendarAnchor(t *testing.T) {
	// A window starting on February 28 can represent several different
	// original anchors. Keep the time of day and subsecond precision.
	feb := time.Date(2026, 2, 28, 18, 15, 4, 123000, time.UTC)
	for _, day := range []int{28, 29, 30, 31} {
		jan := time.Date(2026, 1, day, 18, 15, 4, 123000, time.UTC)
		anchor := MonthDay(jan)
		if got := AddMonths(jan, 1, anchor); !got.Equal(feb) || !AddMonths(got, -1, anchor).Equal(jan) {
			t.Fatalf("anchor %d: %v -> %v", anchor, jan, got)
		}
	}
	if got := AddMonths(feb, -24, MonthDay(feb)); got.Day() != 29 || got.Month() != time.February {
		t.Fatalf("expected leap day, got %v", got)
	}
}
