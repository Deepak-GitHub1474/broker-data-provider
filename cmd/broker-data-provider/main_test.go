package main

import (
	"testing"
	"time"

	"broker-data-provider/internal/model"
)

func TestNextDayStart(t *testing.T) {
	at := func(h, m int) time.Time { return time.Date(2026, 10, 16, h, m, 0, 0, model.IST) }
	if got := nextDayStart(at(7, 59)); !got.Equal(at(8, 0)) {
		t.Fatal(got)
	}
	if got := nextDayStart(at(8, 0)); !got.Equal(at(8, 0).AddDate(0, 0, 1)) {
		t.Fatal(got)
	}
}
