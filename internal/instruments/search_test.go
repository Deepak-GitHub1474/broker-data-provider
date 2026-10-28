package instruments

import (
	"strings"
	"testing"

	"broker-data-provider/internal/model"
)

type fakeLive map[int32]float64

func (f fakeLive) LTP(i int32) float64      { return f[i] }
func (f fakeLive) Turnover(i int32) float64 { return f[i] }

func mk(ex, kind, und, exp string, strike float64, ot, ref string) model.Listing {
	in := model.Instrument{Exchange: ex, Kind: kind, Underlying: und, Expiry: exp, Strike: strike, OptionType: ot}
	in.Token = model.TokenOf(ex, kind, und, exp, strike, ot)
	return model.Listing{Instrument: in, Ref: ref}
}

func tokens(in []model.Instrument) []string {
	out := make([]string, len(in))
	for i, x := range in {
		out[i] = x.Token
	}
	return out
}

const testToday = "2026-10-01"

func TestSmartSearch(t *testing.T) {
	tb, err := Build([]model.Listing{
		mk("NSE", model.Index, "NIFTY", "", 0, "", "0"),
		mk("NSE", model.Index, "FINNIFTY", "", 0, "", "1"),
		mk("NFO", model.Option, "NIFTY", "2026-10-27", 23100, "PE", "2"),
		mk("NFO", model.Option, "NIFTY", "2026-10-27", 23100, "CE", "3"),
		mk("NFO", model.Option, "NIFTY", "2026-10-20", 23100, "CE", "4"),
		mk("NFO", model.Option, "FINNIFTY", "2026-10-20", 23100, "CE", "5"),
		mk("NFO", model.Option, "NIFTY", "2026-10-20", 20000, "CE", "6"),
		mk("NSE", model.Equity, "MARUTI", "", 0, "", "7"),
		mk("NSE", model.Equity, "AXISBANK", "", 0, "", "8"),
		mk("NSE", model.Index, "BANKNIFTY", "", 0, "", "9"),
		mk("NSE", model.Equity, "AUBANK", "", 0, "", "10"),
		mk("NSE", model.Equity, "TCS", "", 0, "", "11"),
		mk("NFO", model.Option, "TCS", "2026-10-27", 2310, "CE", "12"),
	})
	if err != nil {
		t.Fatal(err)
	}
	live := fakeLive{0: 23110, 1: 25300, 8: 900, 10: 100}

	got := tokens(tb.Search("23100", 10, live, testToday))
	want := []string{"NFO:OPT:NIFTY:20261020:23100:CE", "NFO:OPT:NIFTY:20261027:23100:CE", "NFO:OPT:NIFTY:20261027:23100:PE", "NFO:OPT:FINNIFTY:20261020:23100:CE"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("23100: %v", got)
	}
	if got := tokens(tb.Search("231", 3, live, testToday)); strings.Join(got, ",") != "NFO:OPT:NIFTY:20261020:23100:CE,NFO:OPT:NIFTY:20261027:23100:CE,NFO:OPT:NIFTY:20261027:23100:PE" {
		t.Fatalf("partial strike should prefer index options: %v", got)
	}
	if got := tokens(tb.Search("2310", 5, live, testToday)); got[0] != "NFO:OPT:NIFTY:20261020:23100:CE" || got[len(got)-1] != "NFO:OPT:TCS:20261027:2310:CE" {
		t.Fatalf("index options first, then stock options: %v", got)
	}
	if got := tokens(tb.Search("nifty23100ce", 1, live, testToday)); got[0] != "NFO:OPT:NIFTY:20261020:23100:CE" {
		t.Fatalf("joined words: %v", got)
	}
	if got := tokens(tb.Search("bank nifty", 1, live, testToday)); got[0] != "NSE:IDX:BANKNIFTY" {
		t.Fatalf("phrase: %v", got)
	}
	if got := tokens(tb.Search("nifty 50", 1, live, testToday)); got[0] != "NSE:IDX:NIFTY" {
		t.Fatalf("nifty 50: %v", got)
	}
	if got := tokens(tb.Search("nifty ce", 2, live, testToday)); got[0] != "NFO:OPT:NIFTY:20261020:23100:CE" || got[1] != "NFO:OPT:NIFTY:20261020:20000:CE" {
		t.Fatalf("nifty ce: %v", got)
	}
	if got := tokens(tb.Search("nifty 27 oct pe", 5, live, testToday)); len(got) != 1 || got[0] != "NFO:OPT:NIFTY:20261027:23100:PE" {
		t.Fatalf("expiry day: %v", got)
	}
	if got := tokens(tb.Search("maruti", 5, live, testToday)); len(got) != 1 || got[0] != "NSE:EQ:MARUTI" {
		t.Fatalf("maruti read as a month: %v", got)
	}
	if got := tokens(tb.Search("bank", 5, live, testToday)); strings.Join(got, ",") != "NSE:IDX:BANKNIFTY,NSE:EQ:AXISBANK,NSE:EQ:AUBANK" {
		t.Fatalf("bank: %v", got)
	}
	if got := tokens(tb.Search("nifty 23100", 10, live, "2026-10-21")); strings.Join(got, ",") != "NFO:OPT:NIFTY:20261027:23100:CE,NFO:OPT:NIFTY:20261027:23100:PE" {
		t.Fatalf("expired contracts must be skipped: %v", got)
	}
	if _, err := Build([]model.Listing{mk("NSE", model.Index, "X", "", 0, "", "1|1"), mk("NSE", model.Index, "X", "", 0, "", "1|9")}); err == nil {
		t.Fatal("duplicate token accepted")
	}
	v := tb.ChainView("NFO", "NIFTY", "2026-10-21")
	if v == nil || len(v.Expiries) != 1 || v.Spot != "NSE:IDX:NIFTY" {
		t.Fatalf("%+v", v)
	}
}

func TestInSubjectWildcard(t *testing.T) {
	mk := func(ex, kind, und, ref string) model.Listing {
		in := model.Instrument{Exchange: ex, Kind: kind, Underlying: und}
		in.Token = model.TokenOf(ex, kind, und, "", 0, "")
		return model.Listing{Instrument: in, Ref: ref}
	}
	tb, _ := Build([]model.Listing{mk("NSE", model.Equity, "A", "1|1"), mk("NSE", model.Index, "B", "1|2"), mk("BSE", model.Index, "C", "3|1")})
	if n := len(tb.InSubject("md.NSE.>")); n != 2 {
		t.Fatalf("got %d", n)
	}
	if n := len(tb.InSubject("md.NSE.A")); n != 1 {
		t.Fatalf("got %d", n)
	}
}
