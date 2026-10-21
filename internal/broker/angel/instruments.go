package angel

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"broker-data-provider/internal/canonical"
	"broker-data-provider/internal/model"
)

const (
	scripMasterURL     = "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json"
	scripMasterTimeout = 3 * time.Minute
)

var exchangeType = map[string]byte{"NSE": 1, "NFO": 2, "BSE": 3, "BFO": 4}

type scrip struct {
	Token    string `json:"token"`
	Symbol   string `json:"symbol"`
	Name     string `json:"name"`
	Expiry   string `json:"expiry"`
	Strike   string `json:"strike"`
	LotSize  string `json:"lotsize"`
	Type     string `json:"instrumenttype"`
	Exchange string `json:"exch_seg"`
	TickSize string `json:"tick_size"`
}

func (a *Angel) Instruments(ctx context.Context) ([]canonical.Raw, error) {
	path, err := a.scripMaster(ctx)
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
		return nil, fmt.Errorf("angel instruments: %w", err)
	}
	defer zr.Close()

	dec := json.NewDecoder(zr)
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("angel instruments: %w", err)
	}
	out := make([]canonical.Raw, 0, 50_000)
	for dec.More() {
		var s scrip
		if err := dec.Decode(&s); err != nil {
			return nil, fmt.Errorf("angel instruments: %w", err)
		}
		if r, ok := toRaw(&s); ok {
			out = append(out, r)
		}
	}
	return out, nil
}

func toRaw(s *scrip) (canonical.Raw, bool) {
	ex, ok := exchangeType[s.Exchange]
	if !ok || s.Exchange == "BFO" && (s.Type == "FUTSTK" || s.Type == "OPTSTK") {
		return canonical.Raw{}, false
	}
	r := canonical.Raw{
		Ref:      strconv.Itoa(int(ex)) + "|" + s.Token,
		Exchange: s.Exchange,
		Name:     s.Name,
		Symbol:   s.Symbol,
		LotSize:  atoi(s.LotSize),
		TickSize: atof(s.TickSize) / 100,
		OnIndex:  s.Type == "FUTIDX" || s.Type == "OPTIDX",
	}
	switch {
	case s.Type == "AMXIDX" && (s.Exchange == "NSE" || s.Exchange == "BSE"):
		r.Kind = model.Index
	case s.Type == "" && s.Exchange == "NSE" && strings.HasSuffix(s.Symbol, "-EQ"):
		r.Kind = model.Equity
	case s.Type == "FUTIDX" || s.Type == "FUTSTK":
		r.Kind = model.Future
	case s.Type == "OPTIDX" || s.Type == "OPTSTK":
		r.Kind = model.Option
		r.Strike = atof(s.Strike) / 100
		r.OptionType = s.Symbol[len(s.Symbol)-2:]
	default:
		return canonical.Raw{}, false
	}
	if r.Kind == model.Future || r.Kind == model.Option {
		t, err := time.Parse("02Jan2006", s.Expiry)
		if err != nil {
			return canonical.Raw{}, false
		}
		r.Expiry = t.Format(time.DateOnly)
	}
	return r, true
}

func (a *Angel) scripMaster(ctx context.Context) (string, error) {
	if err := os.MkdirAll(a.dataDir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(a.dataDir, "angel-instruments-"+model.Today()+".json.gz")
	if _, err := os.Stat(path); err == nil {
		return path, nil
	}
	old, _ := filepath.Glob(filepath.Join(a.dataDir, "angel-instruments-*"))
	start := time.Now()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, scripMasterURL, nil)
	resp, err := (&http.Client{Timeout: scripMasterTimeout}).Do(req)
	if err != nil {
		return "", fmt.Errorf("angel instruments download: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("angel instruments download: HTTP %d", resp.StatusCode)
	}
	tmp := path + ".part"
	f, err := os.Create(tmp)
	if err != nil {
		return "", err
	}
	zw := gzip.NewWriter(f)
	n, err := io.Copy(zw, resp.Body)
	if cerr := zw.Close(); err == nil {
		err = cerr
	}
	f.Close()
	if err != nil {
		os.Remove(tmp)
		return "", fmt.Errorf("angel instruments download: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", err
	}
	for _, p := range old {
		os.Remove(p)
	}
	a.log.Info("instrument file downloaded", "mb", n>>20, "took", time.Since(start).Round(time.Millisecond).String())
	return path, nil
}

func atoi(s string) int {
	n, _ := strconv.Atoi(s)
	return n
}

func atof(s string) float64 {
	f, _ := strconv.ParseFloat(s, 64)
	return f
}
