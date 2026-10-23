package upstox

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"broker-data-provider/internal/canonical"
	"broker-data-provider/internal/model"
)

const (
	// Upstox publishes the full instrument list as a public file; it needs no login.
	instrumentsURL     = "https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz"
	instrumentsTimeout = 3 * time.Minute
)

// Upstox segments map to the exchange codes every other broker and backend use.
var foExchange = map[string]string{"NSE_FO": "NFO", "BSE_FO": "BFO"}

type instrument struct {
	Segment        string  `json:"segment"`
	Name           string  `json:"name"`
	Exchange       string  `json:"exchange"`
	Type           string  `json:"instrument_type"`
	Key            string  `json:"instrument_key"`
	Symbol         string  `json:"trading_symbol"`
	Expiry         int64   `json:"expiry"`
	Strike         float64 `json:"strike_price"`
	LotSize        int     `json:"lot_size"`
	TickSize       float64 `json:"tick_size"`
	Underlying     string  `json:"underlying_symbol"`
	UnderlyingType string  `json:"underlying_type"`
}

func (u *Upstox) Instruments(ctx context.Context) ([]canonical.Raw, error) {
	path, err := u.instrumentFile(ctx)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return nil, fmt.Errorf("upstox instruments: %w", err)
	}
	defer zr.Close()
	return parseInstruments(zr)
}

func parseInstruments(r io.Reader) ([]canonical.Raw, error) {
	dec := json.NewDecoder(r)
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("upstox instruments: %w", err)
	}
	out := make([]canonical.Raw, 0, 60_000)
	for dec.More() {
		var in instrument
		if err := dec.Decode(&in); err != nil {
			return nil, fmt.Errorf("upstox instruments: %w", err)
		}
		if raw, ok := toRaw(&in); ok {
			out = append(out, raw)
		}
	}
	return out, nil
}

func toRaw(in *instrument) (canonical.Raw, bool) {
	r := canonical.Raw{
		Ref:      in.Key,
		Exchange: in.Exchange,
		Symbol:   in.Symbol,
		LotSize:  in.LotSize,
		TickSize: in.TickSize / 100,
	}
	switch {
	case (in.Segment == "NSE_INDEX" || in.Segment == "BSE_INDEX") && in.Type == "INDEX":
		r.Kind = model.Index
		r.Name = in.Symbol
		r.Symbol = in.Name
		r.LotSize = 1
	case in.Segment == "NSE_EQ" && in.Type == "EQ":
		r.Kind = model.Equity
		r.Name = in.Symbol
	case foExchange[in.Segment] != "" && in.Type == "FUT":
		r.Kind = model.Future
	case foExchange[in.Segment] != "" && (in.Type == "CE" || in.Type == "PE"):
		r.Kind = model.Option
		r.Strike = in.Strike
		r.OptionType = in.Type
	default:
		return canonical.Raw{}, false
	}
	if r.Kind == model.Future || r.Kind == model.Option {
		r.Exchange = foExchange[in.Segment]
		r.Name = in.Underlying
		r.OnIndex = in.UnderlyingType == "INDEX"
		if r.Exchange == "BFO" && !r.OnIndex {
			return canonical.Raw{}, false
		}
		if in.Expiry <= 0 {
			return canonical.Raw{}, false
		}
		r.Expiry = time.UnixMilli(in.Expiry).In(model.IST).Format(time.DateOnly)
	}
	if r.Ref == "" || r.Name == "" {
		return canonical.Raw{}, false
	}
	return r, true
}

// instrumentFile downloads the instrument list once a day and keeps it on disk.
func (u *Upstox) instrumentFile(ctx context.Context) (string, error) {
	if err := os.MkdirAll(u.dataDir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(u.dataDir, "upstox-instruments-"+model.Today()+".json.gz")
	if _, err := os.Stat(path); err == nil {
		return path, nil
	}
	old, _ := filepath.Glob(filepath.Join(u.dataDir, "upstox-instruments-*"))
	start := time.Now()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, instrumentsURL, nil)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := (&http.Client{Timeout: instrumentsTimeout}).Do(req)
	if err != nil {
		return "", fmt.Errorf("upstox instruments download: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("upstox instruments download: HTTP %d", resp.StatusCode)
	}
	tmp := path + ".part"
	f, err := os.Create(tmp)
	if err != nil {
		return "", err
	}
	n, err := io.Copy(f, resp.Body)
	f.Close()
	if err != nil {
		os.Remove(tmp)
		return "", fmt.Errorf("upstox instruments download: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", err
	}
	for _, p := range old {
		os.Remove(p)
	}
	u.log.Info("instrument file downloaded", "mb", n>>20, "took", time.Since(start).Round(time.Millisecond).String())
	return path, nil
}
