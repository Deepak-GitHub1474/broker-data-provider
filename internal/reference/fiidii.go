package reference

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const fiiDiiURL = "https://www.nseindia.com/api/fiidiiTradeReact"

type FiiDii struct {
	Date     string  `json:"date"`
	Category string  `json:"category"`
	Buy      float64 `json:"buy"`
	Sell     float64 `json:"sell"`
	Net      float64 `json:"net"`
}

// Hourly, because NSE publishes in the evening.
func KeepFiiDii(ctx context.Context, kv jetstream.KeyValue, log *slog.Logger) {
	client := &http.Client{Timeout: 20 * time.Second}
	last := savedDate(ctx, kv)
	for {
		rows, err := fetchFiiDii(ctx, client)
		switch {
		case err != nil:
			log.Warn("fii/dii fetch failed, retrying in 1h", "err", err)
		case len(rows) > 0 && rows[0].Date != last:
			b, _ := json.Marshal(rows)
			if _, err := kv.Put(ctx, "fii_dii", b); err != nil {
				log.Warn("fii/dii save failed", "err", err)
			} else {
				last = rows[0].Date
				log.Info("fii/dii updated", "date", last)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Hour):
		}
	}
}

func savedDate(ctx context.Context, kv jetstream.KeyValue) string {
	e, err := kv.Get(ctx, "fii_dii")
	if err != nil {
		return ""
	}
	var rows []FiiDii
	if json.Unmarshal(e.Value(), &rows) != nil || len(rows) == 0 {
		return ""
	}
	return rows[0].Date
}

func fetchFiiDii(ctx context.Context, client *http.Client) ([]FiiDii, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fiiDiiURL, nil)
	req.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/141.0 Safari/537.36")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Referer", "https://www.nseindia.com/reports/fii-dii")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("NSE answered HTTP %d", resp.StatusCode)
	}
	var raw []struct {
		Date     string `json:"date"`
		Category string `json:"category"`
		Buy      string `json:"buyValue"`
		Sell     string `json:"sellValue"`
		Net      string `json:"netValue"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, fmt.Errorf("unreadable NSE reply: %w", err)
	}
	out := make([]FiiDii, 0, len(raw))
	for _, r := range raw {
		d, err := time.Parse("02-Jan-2006", r.Date)
		if err != nil {
			return nil, fmt.Errorf("unexpected NSE date %q", r.Date)
		}
		cat := r.Category
		if cat == "FII/FPI" {
			cat = "FII"
		}
		out = append(out, FiiDii{Date: d.Format(time.DateOnly), Category: cat, Buy: num(r.Buy), Sell: num(r.Sell), Net: num(r.Net)})
	}
	return out, nil
}

func num(s string) float64 {
	f, _ := strconv.ParseFloat(s, 64)
	return f
}
