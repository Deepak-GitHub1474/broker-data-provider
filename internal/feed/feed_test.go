package feed

import (
	"strings"
	"testing"
	"time"

	"broker-data-provider/internal/instruments"
	"broker-data-provider/internal/model"
)

type sink struct{ msgs []string }

func (s *sink) Publish(subject string, data []byte) error {
	s.msgs = append(s.msgs, subject+" "+string(data))
	return nil
}

func table(t *testing.T) *instruments.Table {
	in := model.Instrument{Exchange: "NFO", Kind: model.Future, Underlying: "NIFTY", Expiry: "2026-10-27"}
	in.Token = model.TokenOf(in.Exchange, in.Kind, in.Underlying, in.Expiry, 0, "")
	tb, err := instruments.Build([]model.Listing{{Instrument: in, Ref: "2|1"}})
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func tick(ts, ltp, vol, oi int64) *model.Quote {
	q := &model.Quote{TS: ts}
	q.Set(model.LTP, ltp)
	q.Set(model.Volume, vol)
	q.Set(model.OI, oi)
	return q
}

func TestBarsAndPrevOI(t *testing.T) {
	s := &sink{}
	f := New(table(t), s, nil, nil, map[int32]int64{0: 900})
	min0 := int64(1_792_000_020_000) - int64(1_792_000_020_000)%60_000
	f.OnQuote([]byte("2|1"), tick(min0+1_000, 10000, 100, 1000))
	f.OnQuote([]byte("2|1"), tick(min0+2_000, 10000, 100, 1000)) // nothing new
	f.OnQuote([]byte("2|1"), tick(min0+3_000, 10500, 150, 1000))
	f.OnQuote([]byte("2|1"), tick(min0+4_000, 9900, 180, 1100))
	f.OnQuote([]byte("2|1"), tick(min0+61_000, 10100, 200, 1100)) // next minute closes the first bar

	if f.Unchanged.Load() != 1 {
		t.Fatalf("unchanged %d", f.Unchanged.Load())
	}
	if !strings.Contains(s.msgs[0], `"prev_oi":900`) {
		t.Fatalf("first message lacks prev_oi: %s", s.msgs[0])
	}
	var bars []string
	for _, m := range s.msgs {
		if strings.HasPrefix(m, "bar.NFO.NIFTY ") {
			bars = append(bars, m)
		}
	}
	want := `{"token":"NFO:FUT:NIFTY:20261027","ts":` + itoa(min0) + `,"open":100,"high":105,"low":99,"close":99,"volume":80,"oi":1100}`
	if len(bars) != 1 || bars[0] != "bar.NFO.NIFTY "+want {
		t.Fatalf("bars %v", bars)
	}

	f.FlushBars(min0 + 125_000)
	last := s.msgs[len(s.msgs)-1]
	if !strings.Contains(last, `"volume":20`) || !strings.HasPrefix(last, "bar.") {
		t.Fatalf("flushed bar %s", last)
	}
	if got := f.OpenInterest()["NFO:FUT:NIFTY:20261027"]; got != 1100 {
		t.Fatalf("oi %d", got)
	}
}

func itoa(n int64) string {
	b := []byte{}
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func TestDepthOnlyWhileWatchedAndChanged(t *testing.T) {
	s := &sink{}
	f := New(table(t), s, nil, nil, nil)
	book := &model.Book{}
	book.Bids[0] = model.Level{Price: 10000, Qty: 5, Orders: 1}
	send := func() {
		q := tick(1_000, 10000, 1, 1)
		q.Book = book
		f.OnQuote([]byte("2|1"), q)
	}
	depthMsgs := func() int {
		n := 0
		for _, m := range s.msgs {
			if strings.HasPrefix(m, "depth.NFO.NIFTY ") {
				n++
			}
		}
		return n
	}
	send()
	if depthMsgs() != 0 {
		t.Fatal("depth sent without a watch")
	}
	f.WatchDepth([]int32{0}, time.Now().Add(time.Minute).UnixMilli())
	send()
	send()
	if depthMsgs() != 1 {
		t.Fatalf("want 1 depth message for an unchanged book, got %d", depthMsgs())
	}
	book.Bids[0].Qty = 6
	send()
	if depthMsgs() != 2 {
		t.Fatalf("changed book not sent, got %d", depthMsgs())
	}
}
