package angel

import (
	"encoding/binary"
	"testing"
	"time"

	"broker-data-provider/internal/model"
)

func TestTOTPMatchesRFC6238(t *testing.T) {
	got, err := totp("GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ", time.Unix(59, 0))
	if err != nil || got != "287082" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestDecodeSnapQuote(t *testing.T) {
	b := make([]byte, 379)
	b[0], b[1] = 3, 2
	copy(b[2:], "48704")
	put := func(at int, v int64) { binary.LittleEndian.PutUint64(b[at:], uint64(v)) }
	put(35, 1760600000123)
	put(43, 2534550)
	put(115, 2520000)
	put(131, 1843200)
	binary.LittleEndian.PutUint16(b[147:], 1)
	put(149, 75)
	put(157, 2534500)
	binary.LittleEndian.PutUint16(b[167:], 0)
	put(169, 50)
	put(177, 2534600)
	put(363, 2700000)

	var q model.Quote
	var book model.Book
	ref, ok := decode(b, &q, &book, nil)
	if !ok || string(ref) != "2|48704" {
		t.Fatalf("ref %q ok %v", ref, ok)
	}
	want := map[model.Field]int64{model.LTP: 2534550, model.PrevClose: 2520000, model.OI: 1843200,
		model.Bid: 2534500, model.BidQty: 75, model.Ask: 2534600, model.AskQty: 50, model.High52w: 2700000}
	for f, v := range want {
		if q.V[f] != v {
			t.Errorf("field %d = %d, want %d", f, q.V[f], v)
		}
	}
	if q.Book == nil || q.Book.Bids[0].Price != 2534500 || q.Book.Asks[0].Qty != 50 {
		t.Errorf("book %+v", q.Book)
	}
	if q.TS != 1760600000123 {
		t.Errorf("ts %d", q.TS)
	}
}

func TestBSEStockDerivativesSkippedButSensexKept(t *testing.T) {
	stock := scrip{Token: "1", Symbol: "RELIANCE26OCT1400CE", Name: "RELIANCE", Expiry: "29OCT2026", Strike: "140000", Type: "OPTSTK", Exchange: "BFO"}
	if _, ok := toListing(&stock); ok {
		t.Fatal("BSE stock option kept")
	}
	sensex := scrip{Token: "2", Symbol: "SENSEX26OCT80000CE", Name: "SENSEX", Expiry: "29OCT2026", Strike: "8000000", Type: "OPTIDX", Exchange: "BFO"}
	l, ok := toListing(&sensex)
	if !ok || l.Token != "BFO:OPT:SENSEX:20261029:80000:CE" {
		t.Fatalf("sensex %+v %v", l, ok)
	}
}

func TestBSEIndexUsesShortNameMatchingItsFutures(t *testing.T) {
	idx := scrip{Token: "99919082", Symbol: "SNSX50", Name: "S&P BSE SENSEX 50", Type: "AMXIDX", Exchange: "BSE"}
	l, ok := toListing(&idx)
	if !ok || l.Token != "BSE:IDX:SENSEX50" {
		t.Fatalf("%+v %v", l, ok)
	}
	nse := scrip{Token: "99926000", Symbol: "Nifty 50", Name: "NIFTY", Type: "AMXIDX", Exchange: "NSE"}
	if l, _ := toListing(&nse); l.Token != "NSE:IDX:NIFTY" {
		t.Fatalf("%+v", l)
	}
}
