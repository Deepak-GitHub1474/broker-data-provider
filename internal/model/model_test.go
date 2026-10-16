package model

import "testing"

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
