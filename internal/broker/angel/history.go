package angel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/model"
)

const (
	historyURL = apiBase + "/rest/secure/angelbroking/historical/v1/"
	// Angel allows about 3 history calls a second.
	historyGap   = 400 * time.Millisecond
	historyTries = 3
	angelTime    = "2006-01-02 15:04"
	// Angel refuses an identical repeat request, and past candles never change.
	historyCacheMax = 1000
)

type historyInterval struct {
	name    string
	maxDays int
}

var intervals = map[string]historyInterval{
	"1m": {"ONE_MINUTE", 30}, "3m": {"THREE_MINUTE", 60}, "5m": {"FIVE_MINUTE", 100},
	"10m": {"TEN_MINUTE", 100}, "15m": {"FIFTEEN_MINUTE", 200}, "30m": {"THIRTY_MINUTE", 200},
	"1h": {"ONE_HOUR", 400}, "1d": {"ONE_DAY", 2000},
}

var exchangeName = map[string]string{"1": "NSE", "2": "NFO", "3": "BSE", "4": "BFO"}

func (a *Angel) History(ctx context.Context, ref, interval string, from, to time.Time) ([]model.Candle, error) {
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
		a.histMu.Lock()
		cached, hit := a.histCache[key]
		a.histMu.Unlock()
		if hit {
			return cached, nil
		}
	}
	ex, token, _ := strings.Cut(ref, "|")
	body := map[string]string{
		"exchange": exchangeName[ex], "symboltoken": token, "interval": iv.name,
		"fromdate": from.In(model.IST).Format(angelTime), "todate": to.In(model.IST).Format(angelTime),
	}

	var rows [][]any
	if err := a.history(ctx, "getCandleData", body, &rows); err != nil {
		return nil, err
	}
	out := make([]model.Candle, 0, len(rows))
	byTime := make(map[int64]int, len(rows))
	for _, r := range rows {
		if len(r) < 6 {
			continue
		}
		ts, err := time.Parse(time.RFC3339, fmt.Sprint(r[0]))
		if err != nil {
			continue
		}
		byTime[ts.UnixMilli()] = len(out)
		out = append(out, model.Candle{
			TS: ts.UnixMilli(), Open: num(r[1]), High: num(r[2]), Low: num(r[3]), Close: num(r[4]), Volume: int64(num(r[5])),
		})
	}

	if ex == "2" || ex == "4" {
		var oi []struct {
			Time string  `json:"time"`
			OI   float64 `json:"oi"`
		}
		if err := a.history(ctx, "getOIData", body, &oi); err != nil {
			return nil, err
		}
		for _, p := range oi {
			if ts, err := time.Parse(time.RFC3339, p.Time); err == nil {
				if i, ok := byTime[ts.UnixMilli()]; ok {
					out[i].OI = int64(p.OI)
				}
			}
		}
	}
	if finished {
		a.histMu.Lock()
		if len(a.histCache) >= historyCacheMax {
			a.histCache = map[string][]model.Candle{}
		}
		a.histCache[key] = out
		a.histMu.Unlock()
	}
	return out, nil
}

// history calls one history endpoint, pacing calls and retrying Angel's rate-limit replies.
func (a *Angel) history(ctx context.Context, endpoint string, body map[string]string, out any) error {
	payload, _ := json.Marshal(body)
	for try := 1; ; try++ {
		if err := a.waitHistorySlot(ctx); err != nil {
			return err
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, historyURL+endpoint, bytes.NewReader(payload))
		a.headers(req, a.session().jwt)
		resp, err := a.http.Do(req)
		if err != nil {
			return fmt.Errorf("angel %s: %w", endpoint, err)
		}
		raw, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return fmt.Errorf("angel %s: %w", endpoint, err)
		}
		var reply struct {
			Status    bool            `json:"status"`
			Message   string          `json:"message"`
			ErrorCode string          `json:"errorcode"`
			Data      json.RawMessage `json:"data"`
		}
		if json.Unmarshal(raw, &reply) != nil {
			if try < historyTries && strings.Contains(string(raw), "rate") {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Second):
				}
				continue
			}
			return fmt.Errorf("angel %s: %s", endpoint, strings.TrimSpace(string(raw)))
		}
		if !reply.Status {
			// A session carried over a closed day can expire; relogin is already capped at once per 5 minutes.
			if try == 1 && (reply.ErrorCode == "AG8001" || reply.ErrorCode == "AG8002") && a.relogin(ctx) == nil {
				continue
			}
			return fmt.Errorf("angel %s refused: %s %s", endpoint, reply.ErrorCode, reply.Message)
		}
		if len(reply.Data) == 0 || string(reply.Data) == "null" {
			return nil
		}
		return json.Unmarshal(reply.Data, out)
	}
}

func (a *Angel) waitHistorySlot(ctx context.Context) error {
	a.histMu.Lock()
	defer a.histMu.Unlock()
	if wait := time.Until(a.histLast.Add(historyGap)); wait > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	a.histLast = time.Now()
	return nil
}

func num(v any) float64 {
	f, _ := v.(float64)
	return f
}
