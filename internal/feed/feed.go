package feed

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"broker-data-provider/internal/instruments"
	"broker-data-provider/internal/model"
)

type Publisher interface {
	Publish(subject string, data []byte) error
}

type Stats struct {
	Received  atomic.Int64
	Published atomic.Int64
	Bars      atomic.Int64
	Depths    atomic.Int64
	Unchanged atomic.Int64
	Unknown   atomic.Int64
	Failed    atomic.Int64
}

const barFields = 1<<model.LTP | 1<<model.Volume | 1<<model.OI

type bar struct {
	minute     int64
	done       int64
	o, h, l, c int64
	volStart   int64
	vol        int64
	oi         int64
}

type Feed struct {
	Stats
	t      *instruments.Table
	pub    Publisher
	spot   []bool
	onSpot func(idx int32, ltp int64)
	prevOI []int64

	mu     sync.Mutex
	quotes []model.Quote
	seen   []bool
	bars   []bar
	buf    []byte

	depthUntil []int64
	lastBook   map[int32]model.Book
}

func New(t *instruments.Table, pub Publisher, spots []int32, onSpot func(idx int32, ltp int64), prevOI map[int32]int64) *Feed {
	n := len(t.List)
	f := &Feed{
		t:      t,
		pub:    pub,
		spot:   make([]bool, n),
		onSpot: onSpot,
		prevOI: make([]int64, n),
		quotes: make([]model.Quote, n),
		seen:   make([]bool, n),
		bars:   make([]bar, n),
		buf:    make([]byte, 0, 512),

		depthUntil: make([]int64, n),
		lastBook:   map[int32]model.Book{},
	}
	for _, i := range spots {
		f.spot[i] = true
	}
	for i, oi := range prevOI {
		f.prevOI[i] = oi
	}
	return f
}

func (f *Feed) OnQuote(ref []byte, q *model.Quote) {
	f.Received.Add(1)
	idx, ok := f.t.ByRef(ref)
	if !ok {
		f.Unknown.Add(1)
		return
	}
	f.mu.Lock()
	cur := &f.quotes[idx]
	changed := cur.Merge(q)
	if !f.seen[idx] {
		f.seen[idx] = true
		if oi := f.prevOI[idx]; oi > 0 {
			cur.Set(model.PrevOI, oi)
		}
		changed = cur.Have
		f.bars[idx].volStart = cur.V[model.Volume]
	}
	if q.Book != nil && f.depthUntil[idx] != 0 {
		f.publishBook(idx, cur.TS, q.Book)
	}
	if changed == 0 {
		f.mu.Unlock()
		f.Unchanged.Add(1)
		return
	}
	if changed&barFields != 0 {
		f.updateBar(idx, cur)
	}
	f.buf = model.AppendJSON(f.buf[:0], f.t.List[idx].Token, cur, changed)
	err := f.pub.Publish(f.t.Subject[idx], f.buf)
	ltp := cur.V[model.LTP]
	f.mu.Unlock()

	if err != nil {
		f.Failed.Add(1)
	} else {
		f.Published.Add(1)
	}
	if f.spot[idx] && changed.Has(model.LTP) {
		f.onSpot(idx, ltp)
	}
}

func (f *Feed) updateBar(idx int32, q *model.Quote) {
	b := &f.bars[idx]
	minute := q.TS - q.TS%60_000
	if b.minute != 0 && minute > b.minute {
		f.emitBar(idx, b)
	}
	ltp := q.V[model.LTP]
	if b.minute == 0 {
		// a tick that arrives after its minute was flushed joins the next bar
		b.minute, b.o, b.h, b.l = max(minute, b.done+60_000), ltp, ltp, ltp
	}
	b.h, b.l, b.c = max(b.h, ltp), min(b.l, ltp), ltp
	b.vol, b.oi = q.V[model.Volume], q.V[model.OI]
}

func (f *Feed) WatchDepth(idxs []int32, until int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, i := range idxs {
		f.depthUntil[i] = until
	}
}

func (f *Feed) publishBook(idx int32, ts int64, book *model.Book) {
	if time.Now().UnixMilli() > f.depthUntil[idx] {
		f.depthUntil[idx] = 0
		delete(f.lastBook, idx)
		return
	}
	if last, ok := f.lastBook[idx]; ok && last == *book {
		return
	}
	f.lastBook[idx] = *book
	f.buf = model.AppendBookJSON(f.buf[:0], f.t.List[idx].Token, ts, book)
	if err := f.pub.Publish("depth."+strings.TrimPrefix(f.t.Subject[idx], "md."), f.buf); err != nil {
		f.Failed.Add(1)
	} else {
		f.Depths.Add(1)
	}
}

func (f *Feed) FlushBars(nowMs int64) {
	cutoff := nowMs - nowMs%60_000
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.bars {
		if b := &f.bars[i]; b.minute != 0 && b.minute < cutoff {
			f.emitBar(int32(i), b)
		}
	}
}

func (f *Feed) emitBar(idx int32, b *bar) {
	buf := append(f.buf[:0], `{"token":`...)
	buf = strconv.AppendQuote(buf, f.t.List[idx].Token)
	buf = append(buf, `,"ts":`...)
	buf = strconv.AppendInt(buf, b.minute, 10)
	for _, p := range [...]struct {
		name string
		v    int64
	}{{"open", b.o}, {"high", b.h}, {"low", b.l}, {"close", b.c}} {
		buf = append(buf, `,"`+p.name+`":`...)
		buf = strconv.AppendFloat(buf, float64(p.v)/100, 'f', -1, 64)
	}
	buf = append(buf, `,"volume":`...)
	buf = strconv.AppendInt(buf, b.vol-b.volStart, 10)
	if b.oi != 0 {
		buf = append(buf, `,"oi":`...)
		buf = strconv.AppendInt(buf, b.oi, 10)
	}
	buf = append(buf, '}')
	f.buf = buf
	if err := f.pub.Publish(f.t.BarSubject[idx], buf); err != nil {
		f.Failed.Add(1)
	} else {
		f.Bars.Add(1)
	}
	b.done, b.minute, b.volStart = b.minute, 0, b.vol
}

func (f *Feed) Snapshot(subject string) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	b := []byte{'['}
	for _, idx := range f.t.InSubject(subject) {
		if !f.seen[idx] {
			continue
		}
		if len(b) > 1 {
			b = append(b, ',')
		}
		q := &f.quotes[idx]
		b = model.AppendJSON(b, f.t.List[idx].Token, q, q.Have)
	}
	return append(b, ']')
}

func (f *Feed) LTP(idx int32) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return float64(f.quotes[idx].V[model.LTP]) / 100
}

func (f *Feed) Turnover(idx int32) float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := &f.quotes[idx]
	return float64(q.V[model.Volume]) * float64(q.V[model.LTP]) / 100
}

func (f *Feed) OpenInterest() map[string]int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]int64{}
	for i, q := range f.quotes {
		if f.seen[i] && q.Have.Has(model.OI) {
			out[f.t.List[i].Token] = q.V[model.OI]
		}
	}
	return out
}
