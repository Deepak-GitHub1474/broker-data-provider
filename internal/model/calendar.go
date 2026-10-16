package model

import "time"

// NSE weekday trading holidays; add next year's list when NSE publishes it in December.
var holidays = map[string]bool{
	"2026-01-26": true, "2026-03-03": true, "2026-03-26": true, "2026-03-31": true,
	"2026-04-03": true, "2026-04-14": true, "2026-05-01": true, "2026-05-28": true,
	"2026-06-26": true, "2026-09-14": true, "2026-10-02": true, "2026-10-20": true,
	"2026-11-10": true, "2026-11-24": true, "2026-12-25": true,
}

// Weekend or holiday sessions NSE announces, such as Muhurat trading and Budget day.
var specialSessions = map[string]bool{
	"2026-02-01": true, "2026-11-08": true,
}

func TradingDay(t time.Time) bool {
	d := t.In(IST)
	date := d.Format(time.DateOnly)
	if specialSessions[date] {
		return true
	}
	if holidays[date] {
		return false
	}
	return d.Weekday() != time.Saturday && d.Weekday() != time.Sunday
}
