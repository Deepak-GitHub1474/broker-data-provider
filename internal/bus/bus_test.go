package bus

import (
	"testing"
	"time"

	"broker-data-provider/internal/model"
)

func TestParseTime(t *testing.T) {
	from, _ := parseTime("2026-10-16", false)
	to, _ := parseTime("2026-10-16", true)
	exact, _ := parseTime("2026-10-16 09:15", false)
	if from != time.Date(2026, 10, 16, 0, 0, 0, 0, model.IST) || to != time.Date(2026, 10, 16, 23, 59, 0, 0, model.IST) || exact.Hour() != 9 {
		t.Fatal(from, to, exact)
	}
	if _, err := parseTime("16-10-2026", false); err == nil {
		t.Fatal("bad date accepted")
	}
}
