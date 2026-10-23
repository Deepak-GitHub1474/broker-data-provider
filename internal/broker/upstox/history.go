package upstox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/model"
)

const (
	historyBase     = apiBase + "/v3/historical-candle/"
	historyGap      = 350 * time.Millisecond
	historyTries    = 3
	candleTime      = "2006-01-02T15:04:05-07:00"
	historyCacheMax = 1000
)

type historyInterval struct {
	unit    string
	n       string
	maxDays int
}

// Upstox caps each request: up to 1 month for minute candles up to 15m, a quarter above that.
var intervals = map[string]historyInterval{
	"1m": {"minutes", "1", 30}, "3m": {"minutes", "3", 30}, "5m": {"minutes", "5", 30},
	"10m": {"minutes", "10", 30}, "15m": {"minutes", "15", 30}, "30m": {"minutes", "30", 90},
	"1h": {"hours", "1", 90}, "1d": {"days", "1", 3650},
}

func (u *Upstox) History(ctx context.Context, ref, interval string, from, to time.Time) ([]model.Candle, error) {
	iv, ok := intervals[interval]
	if !ok {
		return nil, fmt.Errorf("%w: interval %q, use one of 1m 3m 5m 10m 15m 30m 1h 1d", broker.ErrBadRequest, interval)
	}
	if !to.After(from) {
		return nil, fmt.Errorf("%w: 'to' must be after 'from'", broker.ErrBadRequest)
	}
	if to.Sub(from) > time.Duration(iv.maxDays)*24*time.Hour {
		return nil, fmt.Errorf("%w: %s candles cover at most %d days per request", broker.ErrBadRequest, interval, iv.maxDays)
	}
	key := fmt.Sprint(ref, interval, from.Unix(), to.Unix())
	finished := to.Before(time.Now().Add(-time.Minute))
	if finished {
		u.histMu.Lock()
		cached, hit := u.histCache[key]
		u.histMu.Unlock()
		if hit {
			return cached, nil
		}
	}

	path := url.PathEscape(ref) + "/" + iv.unit + "/" + iv.n
	today := model.Today()
	fromDay := from.In(model.IST).Format(time.DateOnly)
	toDay := to.In(model.IST).Format(time.DateOnly)
	var rows [][]any
	if fromDay < today {
		lastPast := toDay
		if lastPast >= today {
			lastPast = time.Now().In(model.IST).AddDate(0, 0, -1).Format(time.DateOnly)
		}
		past, err := u.candles(ctx, historyBase+path+"/"+lastPast+"/"+fromDay)
		if err != nil {
			return nil, err
		}
		rows = append(rows, past...)
	}
	if toDay >= today && iv.unit != "days" {
		live, err := u.candles(ctx, historyBase+"intraday/"+path)
		if err != nil {
			return nil, err
		}
		rows = append(rows, live...)
	}

	lo, hi := from.UnixMilli(), to.UnixMilli()
	out := make([]model.Candle, 0, len(rows))
	for _, r := range rows {
		if c, ok := toCandle(r); ok && c.TS >= lo && c.TS <= hi {
			out = append(out, c)
		}
	}
	// Upstox lists candles newest first; backends expect oldest first.
	sort.Slice(out, func(i, j int) bool { return out[i].TS < out[j].TS })
	if finished {
		u.histMu.Lock()
		if len(u.histCache) >= historyCacheMax {
			u.histCache = map[string][]model.Candle{}
		}
		u.histCache[key] = out
		u.histMu.Unlock()
	}
	return out, nil
}

func (u *Upstox) candles(ctx context.Context, endpoint string) ([][]any, error) {
	var reply struct {
		Data struct {
			Candles [][]any `json:"candles"`
		} `json:"data"`
	}
	for try := 1; ; try++ {
		if err := u.waitHistorySlot(ctx); err != nil {
			return nil, err
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		u.authorize(req)
		err := call(u.http, req, &reply)
		if err == nil {
			return reply.Data.Candles, nil
		}
		var ae *apiError
		if errors.As(err, &ae) {
			if ae.tokenRejected() {
				u.rejected()
				return nil, err
			}
			if ae.Status == http.StatusTooManyRequests && try < historyTries {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(time.Second):
				}
				continue
			}
			if ae.Status == http.StatusBadRequest {
				return nil, fmt.Errorf("%w: %s", broker.ErrBadRequest, ae.Message)
			}
		}
		return nil, fmt.Errorf("upstox history: %w", err)
	}
}

// toCandle reads one Upstox candle: [time, open, high, low, close, volume, oi].
func toCandle(r []any) (model.Candle, bool) {
	if len(r) < 6 {
		return model.Candle{}, false
	}
	s, _ := r[0].(string)
	ts, err := time.Parse(candleTime, s)
	if err != nil {
		return model.Candle{}, false
	}
	c := model.Candle{TS: ts.UnixMilli(), Open: num(r[1]), High: num(r[2]), Low: num(r[3]), Close: num(r[4]), Volume: int64(num(r[5]))}
	if len(r) > 6 {
		c.OI = int64(num(r[6]))
	}
	return c, true
}

func (u *Upstox) waitHistorySlot(ctx context.Context) error {
	u.histMu.Lock()
	defer u.histMu.Unlock()
	if wait := time.Until(u.histLast.Add(historyGap)); wait > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	u.histLast = time.Now()
	return nil
}

func num(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case string:
		f, _ := strconv.ParseFloat(n, 64)
		return f
	}
	return 0
}
