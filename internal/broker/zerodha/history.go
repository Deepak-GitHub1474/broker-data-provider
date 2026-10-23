package zerodha

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/model"
)

const (
	// Kite allows 3 historical calls a second.
	historyGap   = 350 * time.Millisecond
	historyTries = 3
	kiteTime     = "2006-01-02 15:04:05"
	candleTime   = "2006-01-02T15:04:05-0700"
	// Past candles never change, so finished ranges are kept.
	historyCacheMax = 1000
)

type historyInterval struct {
	name    string
	maxDays int
}

var intervals = map[string]historyInterval{
	"1m": {"minute", 60}, "3m": {"3minute", 100}, "5m": {"5minute", 100},
	"10m": {"10minute", 100}, "15m": {"15minute", 200}, "30m": {"30minute", 200},
	"1h": {"60minute", 400}, "1d": {"day", 2000},
}

func (z *Zerodha) History(ctx context.Context, ref, interval string, from, to time.Time) ([]model.Candle, error) {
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
		z.histMu.Lock()
		cached, hit := z.histCache[key]
		z.histMu.Unlock()
		if hit {
			return cached, nil
		}
	}

	q := url.Values{
		"from": {from.In(model.IST).Format(kiteTime)},
		"to":   {to.In(model.IST).Format(kiteTime)},
		"oi":   {"1"},
	}
	endpoint := apiBase + "/instruments/historical/" + url.PathEscape(ref) + "/" + iv.name + "?" + q.Encode()
	var reply struct {
		Data struct {
			Candles [][]any `json:"candles"`
		} `json:"data"`
	}
	for try := 1; ; try++ {
		if err := z.waitHistorySlot(ctx); err != nil {
			return nil, err
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		z.authorize(req)
		err := call(z.http, req, &reply)
		if err == nil {
			break
		}
		var ae *apiError
		if errors.As(err, &ae) {
			if ae.tokenRejected() {
				z.rejected()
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
		return nil, fmt.Errorf("kite history: %w", err)
	}

	out := make([]model.Candle, 0, len(reply.Data.Candles))
	for _, r := range reply.Data.Candles {
		if c, ok := toCandle(r); ok {
			out = append(out, c)
		}
	}
	if finished {
		z.histMu.Lock()
		if len(z.histCache) >= historyCacheMax {
			z.histCache = map[string][]model.Candle{}
		}
		z.histCache[key] = out
		z.histMu.Unlock()
	}
	return out, nil
}

// toCandle reads one Kite candle: [time, open, high, low, close, volume, oi?].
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

func (z *Zerodha) waitHistorySlot(ctx context.Context) error {
	z.histMu.Lock()
	defer z.histMu.Unlock()
	if wait := time.Until(z.histLast.Add(historyGap)); wait > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	z.histLast = time.Now()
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
