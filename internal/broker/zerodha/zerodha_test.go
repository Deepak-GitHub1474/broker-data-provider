package zerodha

import (
	"encoding/binary"
	"net/url"
	"strings"
	"testing"

	"broker-data-provider/internal/canonical"
	"broker-data-provider/internal/config"
	"broker-data-provider/internal/model"
)

const sampleInstruments = `instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
256265,1001,NIFTY 50,NIFTY 50,0,,0,0,0,EQ,INDICES,NSE
260105,1016,NIFTY BANK,NIFTY BANK,0,,0,0,0,EQ,INDICES,NSE
257801,1007,NIFTY FIN SERVICE,NIFTY FIN SERVICE,0,,0,0,0,EQ,INDICES,NSE
288009,1125,NIFTY MID SELECT,NIFTY MID SELECT,0,,0,0,0,EQ,INDICES,NSE
264969,1035,INDIA VIX,INDIA VIX,0,,0,0,0,EQ,INDICES,NSE
265,1,SENSEX,SENSEX,0,,0,0,0,EQ,INDICES,BSE
3050241,11915,YESBANK,YES BANK,0,,0,0.01,1,EQ,NSE,NSE
4267265,16669,BAJAJ-AUTO,BAJAJ AUTO,0,,0,0.5,1,EQ,NSE,NSE
1234561,99,SOMECO-BE,SOME CO,0,,0,0.05,1,EQ,NSE,NSE
1234562,98,SGBJUN31-SG,SGB,0,,0,0.01,1,EQ,NSE,NSE
1234563,97,NIFTYIETFINAV,NIFTY ETF INAV,0,,0,0.01,1,EQ,NSE,NSE
421641,1647,BSE FOCUSED IT,BSE INDEX BSE FOCUSED IT,0,,0,0,0,EQ,INDICES,BSE
1000001,51,ENERGY INDEX,BSE ENERGY INDEX,0,,0,0,0,EQ,INDICES,BSE
500325,500325,RELIANCE,RELIANCE INDUSTRIES,0,,0,0.05,1,EQ,BSE,BSE
13238530,51713,NIFTY26OCTFUT,NIFTY,0,2026-10-27,0,0.1,75,FUT,NFO-FUT,NFO
13239042,51715,NIFTY26OCT25000CE,NIFTY,0,2026-10-27,25000,0.05,75,CE,NFO-OPT,NFO
13240322,51720,RELIANCE26OCT1287.5PE,RELIANCE,0,2026-10-27,1287.5,0.05,500,PE,NFO-OPT,NFO
277641478,1084400,SENSEX26OCT80000CE,SENSEX,0,2026-10-29,80000,0.05,20,CE,BFO-OPT,BFO
277641479,1084401,RELIANCE26OCT1400CE,RELIANCE,0,2026-10-29,1400,0.05,500,CE,BFO-OPT,BFO
221605999,865999,FOCIT26OCTFUT,FOCIT,0,2026-10-29,0,0.05,50,FUT,BFO-FUT,BFO
`

func TestInstrumentsGetTheSameTokensAsAngel(t *testing.T) {
	raws, err := parseInstruments(strings.NewReader(sampleInstruments))
	if err != nil {
		t.Fatal(err)
	}
	listings, warnings := canonical.Build(raws)
	got := map[string]string{}
	for _, l := range listings {
		got[l.Ref] = l.Token
	}
	want := map[string]string{
		"256265":    "NSE:IDX:NIFTY",
		"260105":    "NSE:IDX:BANKNIFTY",
		"257801":    "NSE:IDX:FINNIFTY",
		"288009":    "NSE:IDX:MIDCPNIFTY",
		"264969":    "NSE:IDX:INDIAVIX",
		"265":       "BSE:IDX:SENSEX",
		"421641":    "BSE:IDX:FOCIT",
		"1000001":   "BSE:IDX:ENERGY",
		"221605999": "BFO:FUT:FOCIT:20261029",
		"3050241":   "NSE:EQ:YESBANK",
		"4267265":   "NSE:EQ:BAJAJ-AUTO",
		"13238530":  "NFO:FUT:NIFTY:20261027",
		"13239042":  "NFO:OPT:NIFTY:20261027:25000:CE",
		"13240322":  "NFO:OPT:RELIANCE:20261027:1287.5:PE",
		"277641478": "BFO:OPT:SENSEX:20261029:80000:CE",
	}
	if len(got) != len(want) {
		t.Errorf("got %d listings %v", len(got), got)
	}
	for ref, token := range want {
		if got[ref] != token {
			t.Errorf("ref %s: got %q want %q", ref, got[ref], token)
		}
	}
	if len(warnings) != 0 {
		t.Errorf("warnings %+v", warnings)
	}
}

func TestDecodeFullPacketKeepsPaiseOIAndDepth(t *testing.T) {
	p := make([]byte, 184)
	put := func(at int, v uint32) { binary.BigEndian.PutUint32(p[at:], v) }
	put(0, 13239042) // NFO token: low byte 2
	put(4, 2534550)
	put(8, 75)
	put(16, 120000)
	put(40, 2520000)
	put(48, 1843200)
	put(60, 1792729800)
	put(64, 150)
	put(68, 2534500)
	binary.BigEndian.PutUint16(p[72:], 3)
	put(64+5*12, 50)
	put(64+5*12+4, 2534600)

	var q model.Quote
	var book model.Book
	ref, ok := decode(p, &q, &book, nil)
	if !ok || string(ref) != "13239042" {
		t.Fatalf("ref %q ok %v", ref, ok)
	}
	want := map[model.Field]int64{model.LTP: 2534550, model.LTQ: 75, model.Volume: 120000, model.PrevClose: 2520000,
		model.OI: 1843200, model.Bid: 2534500, model.BidQty: 150, model.Ask: 2534600, model.AskQty: 50}
	for f, v := range want {
		if q.V[f] != v {
			t.Errorf("field %d = %d, want %d", f, q.V[f], v)
		}
	}
	if q.TS != 1792729800000 || q.Book.Bids[0].Orders != 3 {
		t.Errorf("ts %d book %+v", q.TS, q.Book.Bids[0])
	}
}

func TestDecodeEquityHasNoOIAndIndexPacket(t *testing.T) {
	p := make([]byte, 184)
	binary.BigEndian.PutUint32(p, 3050241) // NSE token: low byte 1
	binary.BigEndian.PutUint32(p[48:], 999)
	var q model.Quote
	var book model.Book
	decode(p, &q, &book, nil)
	if q.Have.Has(model.OI) {
		t.Error("equity got OI")
	}

	idx := make([]byte, 32)
	binary.BigEndian.PutUint32(idx, 256265)
	binary.BigEndian.PutUint32(idx[4:], 2268765)
	binary.BigEndian.PutUint32(idx[20:], 2281135)
	binary.BigEndian.PutUint32(idx[28:], 1792729800)
	if _, ok := decode(idx, &q, &book, nil); !ok || q.V[model.LTP] != 2268765 || q.V[model.PrevClose] != 2281135 || q.TS != 1792729800000 {
		t.Errorf("index quote %+v", q)
	}
}

func TestEachPacketSplitsFrameAndSkipsHeartbeat(t *testing.T) {
	frame := []byte{0, 2, 0, 8, 0, 0, 0, 1, 0, 0, 0, 9, 0, 8, 0, 0, 0, 2, 0, 0, 0, 7}
	var n int
	if err := eachPacket(frame, func(p []byte) { n++ }); err != nil || n != 2 {
		t.Fatalf("packets %d err %v", n, err)
	}
	n = 0
	eachPacket([]byte{0}, func([]byte) { n++ })
	if n != 0 {
		t.Fatal("heartbeat produced packets")
	}
	if err := eachPacket([]byte{0, 1, 0, 8, 0}, func([]byte) {}); err == nil {
		t.Fatal("short frame not reported")
	}
}

func TestToCandle(t *testing.T) {
	c, ok := toCandle([]any{"2026-10-23T09:15:00+0530", 22700.5, 22710.0, 22690.0, 22705.25, 1500.0, 12345.0})
	if !ok || c.TS != 1792727100000 || c.Close != 22705.25 || c.Volume != 1500 || c.OI != 12345 {
		t.Fatalf("got %+v ok %v", c, ok)
	}
}

func TestLoginURLCarriesStateBack(t *testing.T) {
	u, _ := url.Parse(Flow(config.Keys{APIKey: "kitekey"}).AuthURL("abc123"))
	q := u.Query()
	if u.Host != "kite.zerodha.com" || q.Get("api_key") != "kitekey" || q.Get("v") != "3" || q.Get("redirect_params") != "state=abc123" {
		t.Fatalf("got %s", u)
	}
}
