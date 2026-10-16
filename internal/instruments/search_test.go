package instruments

import (
	"testing"

	"broker-data-provider/internal/model"
)

func TestSearchOrdersStocksBeforeOptions(t *testing.T) {
	mk := func(ex, kind, und, exp string, strike float64, ot, ref string) model.Listing {
		in := model.Instrument{Exchange: ex, Kind: kind, Underlying: und, Expiry: exp, Strike: strike, OptionType: ot}
		in.Token = model.TokenOf(ex, kind, und, exp, strike, ot)
		return model.Listing{Instrument: in, Ref: ref}
	}
	tb, err := Build([]model.Listing{
		mk("NFO", model.Option, "NIFTY", "2026-10-27", 25000, "CE", "2|3"),
		mk("NFO", model.Option, "NIFTY", "2026-10-20", 25000, "CE", "2|2"),
		mk("NSE", model.Index, "NIFTY", "", 0, "", "1|1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	got := tb.Search("nifty 25000 ce", 10)
	if len(got) != 2 || got[0].Expiry != "2026-10-20" {
		t.Fatalf("%+v", got)
	}
	if all := tb.Search("nifty", 10); all[0].Kind != model.Index {
		t.Fatalf("index not first: %+v", all[0])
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
