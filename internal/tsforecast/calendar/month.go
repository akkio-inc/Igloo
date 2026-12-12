// Package calendar keeps local and hosted forecasts on the same month grid.
package calendar

import "time"

// MonthDay preserves a month-end anchor even when the first month is short.
func MonthDay(start time.Time) int {
	if start.AddDate(0, 0, 1).Day() == 1 {
		return 31
	}
	return start.Day()
}

// AddMonths clamps the anchor to the last day of the destination month.
// Always use the original anchor, even after a short month such as February.
func AddMonths(start time.Time, months, day int) time.Time {
	last := time.Date(start.Year(), start.Month()+time.Month(months)+1, 0,
		start.Hour(), start.Minute(), start.Second(), start.Nanosecond(), start.Location())
	return last.AddDate(0, 0, min(day, last.Day())-last.Day())
}
