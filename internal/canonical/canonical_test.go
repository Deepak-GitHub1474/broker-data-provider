package canonical

import (
	"testing"

	"broker-data-provider/internal/model"
)

func TestKnownInstrumentsGetStandardTokens(t *testing.T) {
	cases := []struct {
		raw  Raw
		want string
	}{
		{Raw{Exchange: "NSE", Kind: model.Index, Name: "NIFTY", Symbol: "Nifty 50"}, "NSE:IDX:NIFTY"},
		{Raw{Exchange: "NSE", Kind: model.Index, Name: "BANKNIFTY", Symbol: "Nifty Bank"}, "NSE:IDX:BANKNIFTY"},
		{Raw{Exchange: "NSE", Kind: model.Index, Name: "INDIA VIX", Symbol: "India VIX"}, "NSE:IDX:INDIAVIX"},
		{Raw{Exchange: "NSE", Kind: model.Index, Name: "NIFTY 500", Symbol: "Nifty 500"}, "NSE:IDX:NIFTY500"},
		{Raw{Exchange: "BSE", Kind: model.Index, Name: "SENSEX", Symbol: "SENSEX"}, "BSE:IDX:SENSEX"},
		{Raw{Exchange: "BSE", Kind: model.Index, Name: "S&P BSE SENSEX 50", Symbol: "SNSX50"}, "BSE:IDX:SENSEX50"},
		{Raw{Exchange: "BSE", Kind: model.Index, Name: "S&P BSE 500", Symbol: "BSE500"}, "BSE:IDX:BSE500"},
		{Raw{Exchange: "NSE", Kind: model.Equity, Name: "M&M", Symbol: "M&M-EQ"}, "NSE:EQ:M&M"},
		{Raw{Exchange: "NSE", Kind: model.Equity, Name: "BAJAJ-AUTO", Symbol: "BAJAJ-AUTO-EQ"}, "NSE:EQ:BAJAJ-AUTO"},
		{Raw{Exchange: "NFO", Kind: model.Future, OnIndex: true, Name: "NIFTY", Expiry: "2026-10-27"}, "NFO:FUT:NIFTY:20261027"},
		{Raw{Exchange: "NFO", Kind: model.Option, OnIndex: true, Name: "NIFTY", Expiry: "2026-10-27", Strike: 25000, OptionType: "CE"}, "NFO:OPT:NIFTY:20261027:25000:CE"},
		{Raw{Exchange: "NFO", Kind: model.Option, Name: "RELIANCE", Expiry: "2026-10-27", Strike: 1287.5, OptionType: "PE"}, "NFO:OPT:RELIANCE:20261027:1287.5:PE"},
		{Raw{Exchange: "BFO", Kind: model.Future, OnIndex: true, Name: "SENSEX50", Expiry: "2026-10-29"}, "BFO:FUT:SENSEX50:20261029"},
	}
	raws := make([]Raw, len(cases))
	for i, c := range cases {
		c.raw.Ref = c.want
		raws[i] = c.raw
	}
	got, warnings := Build(raws)
	if len(got) != len(cases) {
		t.Fatalf("got %d listings", len(got))
	}
	for i, c := range cases {
		if got[i].Token != c.want {
			t.Errorf("%+v: got %s want %s", c.raw, got[i].Token, c.want)
		}
	}
	if len(warnings) != 0 {
		t.Errorf("unexpected warnings %+v", warnings)
	}
}

func TestChecksFlagDuplicatesAndUnmatchedIndexFnO(t *testing.T) {
	raws := []Raw{
		{Ref: "a", Exchange: "NSE", Kind: model.Index, Name: "NIFTY"},
		{Ref: "b", Exchange: "NSE", Kind: model.Index, Name: "NIFTY"},
		{Ref: "c", Exchange: "BFO", Kind: model.Future, OnIndex: true, Name: "NEWIDX", Expiry: "2026-10-29"},
	}
	got, warnings := Build(raws)
	if len(got) != 2 || got[0].Ref != "a" {
		t.Fatalf("duplicate not skipped: %+v", got)
	}
	if len(warnings) != 2 || warnings[0].Examples[0] != "NSE:IDX:NIFTY" || warnings[1].Examples[0] != "BFO:NEWIDX" {
		t.Fatalf("warnings %+v", warnings)
	}
}
