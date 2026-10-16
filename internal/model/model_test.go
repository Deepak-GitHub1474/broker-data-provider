package model

import (
	"testing"
	"time"
)

func TestTokenOf(t *testing.T) {
	cases := map[string]string{
		TokenOf("NSE", Equity, "RELIANCE", "", 0, ""):                  "NSE:EQ:RELIANCE",
		TokenOf("NFO", Future, "NIFTY", "2026-10-27", 0, ""):           "NFO:FUT:NIFTY:20261027",
		TokenOf("NFO", Option, "NIFTY", "2026-10-27", 25000, "CE"):     "NFO:OPT:NIFTY:20261027:25000:CE",
		TokenOf("NFO", Option, "RELIANCE", "2026-10-27", 1287.5, "PE"): "NFO:OPT:RELIANCE:20261027:1287.5:PE",
	}
	for got, want := range cases {
		if got != want {
			t.Errorf("got %s want %s", got, want)
		}
	}
}

func TestMergeSendsOnlyChanges(t *testing.T) {
	var cur, u Quote
	u.Set(LTP, 11250)
	u.Set(OI, 100)
	cur.Merge(&u)
	u = Quote{TS: 5}
	u.Set(LTP, 11250)
	u.Set(OI, 120)
	changed := cur.Merge(&u)
	if changed != 1<<OI {
		t.Fatalf("changed %b", changed)
	}
	got := string(AppendJSON(nil, "NSE:EQ:X", &cur, changed))
	if got != `{"token":"NSE:EQ:X","ts":5,"oi":120}` {
		t.Fatal(got)
	}
}

func TestCalendar(t *testing.T) {
	for date := range holidays {
		d, err := time.ParseInLocation(time.DateOnly, date, IST)
		if err != nil || d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
			t.Errorf("holiday %s must be a valid weekday", date)
		}
		if specialSessions[date] {
			t.Errorf("%s is both a holiday and a special session", date)
		}
	}
	for date := range specialSessions {
		if _, err := time.ParseInLocation(time.DateOnly, date, IST); err != nil {
			t.Errorf("special session %s is not a date", date)
		}
	}
	day := func(s string) time.Time { d, _ := time.ParseInLocation(time.DateOnly, s, IST); return d }
	cases := map[string]bool{"2026-10-16": true, "2026-10-17": false, "2026-10-18": false, "2026-10-20": false, "2026-11-08": true, "2026-11-10": false}
	for date, want := range cases {
		if got := TradingDay(day(date)); got != want {
			t.Errorf("TradingDay(%s) = %v, want %v", date, got, want)
		}
	}
}
