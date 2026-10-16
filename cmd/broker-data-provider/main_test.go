package main

import (
	"testing"
	"time"

	"broker-data-provider/internal/model"
)

func ist(month time.Month, day, h, m int) time.Time {
	return time.Date(2026, month, day, h, m, 0, 0, model.IST)
}

func TestNextDayStart(t *testing.T) {
	cases := []struct{ now, want time.Time }{
		{ist(10, 16, 7, 59), ist(10, 16, 8, 0)},
		{ist(10, 16, 8, 0), ist(10, 19, 8, 0)},
		{ist(10, 17, 12, 0), ist(10, 19, 8, 0)},
		{ist(10, 19, 9, 0), ist(10, 21, 8, 0)},
		{ist(11, 6, 9, 0), ist(11, 8, 8, 0)},
		{ist(11, 8, 9, 0), ist(11, 9, 8, 0)},
		{ist(11, 9, 9, 0), ist(11, 11, 8, 0)},
	}
	for _, c := range cases {
		if got := nextDayStart(c.now); !got.Equal(c.want) {
			t.Errorf("nextDayStart(%s) = %s, want %s", c.now, got, c.want)
		}
	}
}

func TestStreamEnd(t *testing.T) {
	cases := []struct{ now, want time.Time }{
		{ist(10, 16, 8, 0), ist(10, 17, 0, 0)},
		{ist(10, 17, 8, 0), ist(10, 18, 0, 0)},
		{ist(10, 14, 8, 0), ist(10, 17, 0, 0)},
		{ist(10, 19, 8, 0), ist(10, 20, 0, 0)},
		{ist(11, 8, 8, 0), ist(11, 10, 0, 0)},
	}
	for _, c := range cases {
		if got := streamEnd(c.now); !got.Equal(c.want) {
			t.Errorf("streamEnd(%s) = %s, want %s", c.now, got, c.want)
		}
	}
}
