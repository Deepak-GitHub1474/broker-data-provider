package upstox

import (
	"encoding/base64"
	"encoding/binary"
	"math"
	"net/url"
	"testing"

	"broker-data-provider/internal/canonical"
	"broker-data-provider/internal/config"
	"broker-data-provider/internal/model"
)

// enc builds protobuf bytes for tests, mirroring MarketDataFeedV3.proto.
type enc []byte

func (e enc) key(field, wire int) enc { return binary.AppendUvarint(e, uint64(field<<3|wire)) }
func (e enc) varint(field int, v int64) enc {
	return binary.AppendUvarint(e.key(field, wireVarint), uint64(v))
}
func (e enc) double(field int, v float64) enc {
	return binary.LittleEndian.AppendUint64(e.key(field, wireFixed64), math.Float64bits(v))
}
func (e enc) msg(field int, body []byte) enc {
	e = binary.AppendUvarint(e.key(field, wireBytes), uint64(len(body)))
	return append(e, body...)
}

func feedResponse(ref string, feed []byte) []byte {
	entry := enc{}.msg(1, []byte(ref)).msg(2, feed)
	return enc{}.varint(1, 1).msg(2, entry).varint(3, 1792729800000)
}

func TestDecodeMarketFullFeed(t *testing.T) {
	ltpc := enc{}.double(1, 25345.5).varint(2, 1792729800123).varint(3, 75).double(4, 25200)
	level := enc{}.varint(1, 150).double(2, 25345).varint(3, 50).double(4, 25346)
	day := enc{}.msg(1, []byte("1d")).double(2, 25100).double(3, 25400.05).double(4, 25050)
	minute := enc{}.msg(1, []byte("I1")).double(2, 1).double(3, 1).double(4, 1)
	market := enc{}.msg(1, ltpc).msg(2, enc{}.msg(1, level)).msg(4, enc{}.msg(1, minute).msg(1, day)).
		double(5, 25300.25).varint(6, 120000).double(7, 1843200).double(9, 5000).double(10, 7000)
	feed := enc{}.msg(2, enc{}.msg(1, market)).varint(4, 1)

	var q model.Quote
	var book model.Book
	var got string
	err := eachFeed(feedResponse("NSE_FO|50978", feed), func(ref, f []byte) {
		got = string(ref)
		if !decode(ref, f, &q, &book) {
			t.Fatal("decode failed")
		}
	})
	if err != nil || got != "NSE_FO|50978" {
		t.Fatalf("ref %q err %v", got, err)
	}
	want := map[model.Field]int64{
		model.LTP: 2534550, model.LTQ: 75, model.PrevClose: 2520000, model.ATP: 2530025, model.Volume: 120000,
		model.OI: 1843200, model.TotalBuyQty: 5000, model.TotalSellQty: 7000, model.Open: 2510000,
		model.High: 2540005, model.Low: 2505000, model.Bid: 2534500, model.BidQty: 150, model.Ask: 2534600, model.AskQty: 50,
	}
	for f, v := range want {
		if q.V[f] != v {
			t.Errorf("field %d = %d, want %d", f, q.V[f], v)
		}
	}
	if q.TS != 1792729800123 || q.Book == nil {
		t.Errorf("ts %d book %v", q.TS, q.Book)
	}
}

func TestDecodeIndexFeedAndEquityHasNoOI(t *testing.T) {
	ltpc := enc{}.double(1, 22687.65).double(4, 22811.35)
	day := enc{}.msg(1, []byte("1d")).double(2, 22800).double(3, 22850).double(4, 22600)
	feed := enc{}.msg(2, enc{}.msg(2, enc{}.msg(1, ltpc).msg(2, enc{}.msg(1, day))))
	var q model.Quote
	var book model.Book
	if !decode([]byte("NSE_INDEX|Nifty 50"), feed, &q, &book) || q.V[model.LTP] != 2268765 || q.V[model.PrevClose] != 2281135 || q.V[model.Low] != 2260000 {
		t.Fatalf("index %+v", q.V)
	}

	market := enc{}.msg(1, enc{}.double(1, 16.05)).double(7, 999)
	if !decode([]byte("NSE_EQ|INE528G01035"), enc{}.msg(2, enc{}.msg(1, market)), &q, &book) || q.Have.Has(model.OI) {
		t.Fatalf("equity got OI or failed: %+v", q)
	}
}

func TestMalformedFeedIsRejected(t *testing.T) {
	if err := eachFeed([]byte{0x12, 0xff, 0x01}, func([]byte, []byte) {}); err == nil {
		t.Fatal("truncated message accepted")
	}
}

func TestInstrumentsGetStandardTokens(t *testing.T) {
	ins := []instrument{
		{Segment: "NSE_INDEX", Exchange: "NSE", Type: "INDEX", Key: "NSE_INDEX|Nifty 50", Symbol: "NIFTY", Name: "Nifty 50"},
		{Segment: "NSE_INDEX", Exchange: "NSE", Type: "INDEX", Key: "NSE_INDEX|India VIX", Symbol: "INDIA VIX", Name: "India VIX"},
		{Segment: "BSE_INDEX", Exchange: "BSE", Type: "INDEX", Key: "BSE_INDEX|SENSEX50", Symbol: "SENSEX50", Name: "BSE SENSEX 50"},
		{Segment: "NSE_EQ", Exchange: "NSE", Type: "EQ", Key: "NSE_EQ|INE528G01035", Symbol: "YESBANK", Name: "YES BANK LIMITED", LotSize: 1, TickSize: 1},
		{Segment: "NSE_EQ", Exchange: "NSE", Type: "SG", Key: "NSE_EQ|X", Symbol: "SGB", Name: "SGB"},
		{Segment: "NSE_FO", Exchange: "NSE", Type: "CE", Key: "NSE_FO|50978", Symbol: "NIFTY 27000 CE 29 DEC 26", Underlying: "NIFTY", UnderlyingType: "INDEX", Expiry: 1798568999000, Strike: 27000, LotSize: 65, TickSize: 5},
		{Segment: "NSE_FO", Exchange: "NSE", Type: "FUT", Key: "NSE_FO|59150", Underlying: "VEDL", UnderlyingType: "EQUITY", Expiry: 1798568999000},
		{Segment: "BSE_FO", Exchange: "BSE", Type: "CE", Key: "BSE_FO|1", Underlying: "RELIANCE", UnderlyingType: "EQUITY", Expiry: 1798568999000, Strike: 1400},
	}
	var raws []canonical.Raw
	for i := range ins {
		if r, ok := toRaw(&ins[i]); ok {
			raws = append(raws, r)
		}
	}
	listings, warnings := canonical.Build(raws)
	want := []string{"NSE:IDX:NIFTY", "NSE:IDX:INDIAVIX", "BSE:IDX:SENSEX50", "NSE:EQ:YESBANK", "NFO:OPT:NIFTY:20261229:27000:CE", "NFO:FUT:VEDL:20261229"}
	if len(listings) != len(want) {
		t.Fatalf("got %d listings %+v", len(listings), listings)
	}
	for i, w := range want {
		if listings[i].Token != w {
			t.Errorf("got %s want %s", listings[i].Token, w)
		}
	}
	if listings[3].TickSize != 0.01 || listings[4].TickSize != 0.05 {
		t.Errorf("tick sizes %v %v", listings[3].TickSize, listings[4].TickSize)
	}
	if len(warnings) != 0 {
		t.Errorf("warnings %+v", warnings)
	}
}

func TestToCandle(t *testing.T) {
	c, ok := toCandle([]any{"2026-10-23T09:15:00+05:30", 22700.5, 22710.0, 22690.0, 22705.25, 1500.0, 12345.0})
	if !ok || c.TS != 1792727100000 || c.Close != 22705.25 || c.Volume != 1500 || c.OI != 12345 {
		t.Fatalf("got %+v ok %v", c, ok)
	}
}

func TestLoginURL(t *testing.T) {
	u, _ := url.Parse(Flow(config.Keys{APIKey: "upkey"}, "https://bdp.example/callback").AuthURL("st1"))
	q := u.Query()
	if u.Host != "api.upstox.com" || q.Get("client_id") != "upkey" || q.Get("redirect_uri") != "https://bdp.example/callback" || q.Get("state") != "st1" || q.Get("response_type") != "code" {
		t.Fatalf("got %s", u)
	}
}

func TestTokenExpiryReadsJWT(t *testing.T) {
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"X","exp":1821996000}`))
	exp, err := TokenExpiry("h." + payload + ".s")
	if err != nil || exp.Unix() != 1821996000 {
		t.Fatalf("got %v %v", exp, err)
	}
	if _, err := TokenExpiry("not-a-jwt"); err == nil {
		t.Fatal("bad token accepted")
	}
}

func TestYearRangeStretchesWhenTodayBreaksIt(t *testing.T) {
	r := ranges{by: map[string]yearRange{"NSE_EQ|X": {high: 20000, low: 10000}}}
	q := model.Quote{}
	q.Set(model.High, 20500)
	q.Set(model.Low, 15000)
	r.widen([]byte("NSE_EQ|X"), &q)
	if q.V[model.High52w] != 20500 || q.Have.Has(model.Low52w) {
		t.Fatalf("high broke: %+v", q.V)
	}
	q = model.Quote{}
	q.Set(model.High, 19000)
	q.Set(model.Low, 9000)
	r.widen([]byte("NSE_EQ|X"), &q)
	if q.Have.Has(model.High52w) || q.V[model.Low52w] != 9000 {
		t.Fatalf("low broke: %+v", q.V)
	}
	q = model.Quote{}
	q.Set(model.High, 30000)
	r.widen([]byte("NSE_EQ|Y"), &q)
	if q.Have.Has(model.High52w) {
		t.Fatal("unknown stock got a range")
	}
}
