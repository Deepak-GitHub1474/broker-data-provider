package upstox

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/model"
)

// The Upstox feed carries no circuit limits or 52-week range, which Angel One streams.
// Circuits come from the quote API and the 52-week range from a year of daily candles,
// both in the background and paced well inside Upstox's limits.
const (
	extrasEvery    = 15 * time.Minute
	extrasSettle   = 30 * time.Second
	quotesURL      = apiBase + "/v2/market-quote/quotes"
	quotesPerCall  = 500
	quotesGap      = time.Second
	yearOfCandles  = 365 * 24 * time.Hour
	equityKeyStart = "NSE_EQ|"
)

type yearRange struct{ high, low int64 }

// ranges keeps each equity's 52-week range so live ticks can raise it when today breaks it.
type ranges struct {
	mu sync.RWMutex
	by map[string]yearRange
}

func (r *ranges) get(ref []byte) (yearRange, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.by[string(ref)]
	return v, ok
}

func (r *ranges) has(ref string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.by[ref]
	return ok
}

func (r *ranges) set(ref string, v yearRange) {
	r.mu.Lock()
	r.by[ref] = v
	r.mu.Unlock()
}

// widen applies the 52-week range to a live quote, stretched by today's high and low.
func (r *ranges) widen(ref []byte, q *model.Quote) {
	if !q.Have.Has(model.High) && !q.Have.Has(model.Low) {
		return
	}
	yr, ok := r.get(ref)
	if !ok {
		return
	}
	if h := q.V[model.High]; q.Have.Has(model.High) && h > yr.high {
		q.Set(model.High52w, h)
	}
	if l := q.V[model.Low]; q.Have.Has(model.Low) && l > 0 && l < yr.low {
		q.Set(model.Low52w, l)
	}
}

// stretch widens a stored 52-week range with today's high and low; only the range fields
// are set, so an older day high never overwrites a newer live one.
func (r *ranges) stretch(ref string, high, low int64, q *model.Quote) {
	r.mu.Lock()
	defer r.mu.Unlock()
	yr, ok := r.by[ref]
	if !ok {
		return
	}
	if high > yr.high {
		yr.high = high
		q.Set(model.High52w, high)
	}
	if low > 0 && low < yr.low {
		yr.low = low
		q.Set(model.Low52w, low)
	}
	r.by[ref] = yr
}

func (u *Upstox) keepExtras(ctx context.Context, on broker.OnQuote) {
	// Option windows are subscribed just after the stream starts; let them settle first.
	select {
	case <-ctx.Done():
		return
	case <-time.After(extrasSettle):
	}
	for {
		refs := u.subscribedRefs()
		u.yearRanges(ctx, refs, on)
		u.circuits(ctx, refs, on)
		select {
		case <-ctx.Done():
			return
		case <-time.After(extrasEvery):
		}
	}
}

func (u *Upstox) subscribedRefs() []string {
	u.pool.mu.Lock()
	defer u.pool.mu.Unlock()
	refs := make([]string, 0, len(u.pool.where))
	for r := range u.pool.where {
		if !strings.Contains(r, "_INDEX|") {
			refs = append(refs, r)
		}
	}
	return refs
}

// circuits reads circuit limits for streamed instruments, up to 500 per call.
func (u *Upstox) circuits(ctx context.Context, refs []string, on broker.OnQuote) {
	for start := 0; start < len(refs) && ctx.Err() == nil; start += quotesPerCall {
		batch := refs[start:min(start+quotesPerCall, len(refs))]
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, quotesURL+"?instrument_key="+url.QueryEscape(strings.Join(batch, ",")), nil)
		u.authorize(req)
		var reply struct {
			Data map[string]struct {
				Key   string  `json:"instrument_token"`
				Lower float64 `json:"lower_circuit_limit"`
				Upper float64 `json:"upper_circuit_limit"`
				Day   struct {
					High float64 `json:"high"`
					Low  float64 `json:"low"`
				} `json:"ohlc"`
			} `json:"data"`
		}
		if err := call(u.http, req, &reply); err != nil {
			if ae, ok := err.(*apiError); ok && ae.tokenRejected() {
				u.rejected()
				return
			}
			u.log.Warn("circuit limits not read", "err", err)
			return
		}
		now := time.Now().UnixMilli()
		var q model.Quote
		for _, v := range reply.Data {
			if v.Key == "" || v.Lower <= 0 || v.Upper <= 0 {
				continue
			}
			q = model.Quote{TS: now}
			q.Set(model.LowerCircuit, paise(v.Lower))
			q.Set(model.UpperCircuit, paise(v.Upper))
			u.ranges.stretch(v.Key, paise(v.Day.High), paise(v.Day.Low), &q)
			on([]byte(v.Key), &q)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(quotesGap):
		}
	}
}

// yearRanges works out the 52-week high and low of streamed equities that do not have one
// yet, from daily candles up to today; live ticks extend it if today breaks it later.
func (u *Upstox) yearRanges(ctx context.Context, refs []string, on broker.OnQuote) {
	to := time.Now().In(model.IST)
	from := to.Add(-yearOfCandles)
	done := 0
	for _, ref := range refs {
		if ctx.Err() != nil {
			return
		}
		if !strings.HasPrefix(ref, equityKeyStart) || u.ranges.has(ref) {
			continue
		}
		rows, err := u.candles(ctx, historyBase+url.PathEscape(ref)+"/days/1/"+to.Format(time.DateOnly)+"/"+from.Format(time.DateOnly))
		if err != nil {
			if ae, ok := err.(*apiError); ok && ae.tokenRejected() {
				return
			}
			u.log.Warn("52-week range not read", "ref", ref, "err", err)
			continue
		}
		var yr yearRange
		for _, r := range rows {
			c, ok := toCandle(r)
			if !ok || c.High <= 0 || c.Low <= 0 {
				continue
			}
			if h := paise(c.High); h > yr.high {
				yr.high = h
			}
			if l := paise(c.Low); yr.low == 0 || l < yr.low {
				yr.low = l
			}
		}
		if yr.high == 0 {
			continue
		}
		u.ranges.set(ref, yr)
		q := model.Quote{TS: time.Now().UnixMilli()}
		q.Set(model.High52w, yr.high)
		q.Set(model.Low52w, yr.low)
		on([]byte(ref), &q)
		done++
	}
	if done > 0 {
		u.log.Info("52-week ranges ready", "added", done)
	}
}
