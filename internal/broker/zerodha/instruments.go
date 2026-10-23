package zerodha

import (
	"compress/gzip"
	"context"
	"encoding/csv"
	"errors"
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

const instrumentsTimeout = 3 * time.Minute

// Kite lists indices by their exchange names; the F&O and every other broker use the short ones.
var indexNames = map[string]string{
	"NIFTY 50":          "NIFTY",
	"NIFTY BANK":        "BANKNIFTY",
	"NIFTY FIN SERVICE": "FINNIFTY",
	"NIFTY MID SELECT":  "MIDCPNIFTY",
	"NIFTY NEXT 50":     "NIFTYNXT50",
	"BSE FOCUSED IT":    "FOCIT",
}

// Underlyings whose F&O is on an index; Kite does not mark index F&O itself.
var indexUnderlyings = map[string]bool{
	"NIFTY": true, "BANKNIFTY": true, "FINNIFTY": true, "MIDCPNIFTY": true, "NIFTYNXT50": true,
	"SENSEX": true, "BANKEX": true, "SENSEX50": true, "FOCIT": true,
}

type column int

const (
	colToken column = iota
	colSymbol
	colName
	colExpiry
	colStrike
	colTick
	colLot
	colType
	colSegment
	colExchange
	numColumns
)

var header = [numColumns]string{
	colToken: "instrument_token", colSymbol: "tradingsymbol", colName: "name", colExpiry: "expiry",
	colStrike: "strike", colTick: "tick_size", colLot: "lot_size", colType: "instrument_type",
	colSegment: "segment", colExchange: "exchange",
}

func (z *Zerodha) Instruments(ctx context.Context) ([]canonical.Raw, error) {
	path, err := z.instrumentFile(ctx)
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
		return nil, fmt.Errorf("kite instruments: %w", err)
	}
	defer zr.Close()
	return parseInstruments(zr)
}

func parseInstruments(r io.Reader) ([]canonical.Raw, error) {
	cr := csv.NewReader(r)
	cr.ReuseRecord = true
	first, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("kite instruments: %w", err)
	}
	var at [numColumns]int
	for c := range at {
		at[c] = -1
	}
	for i, name := range first {
		for c, want := range header {
			if name == want {
				at[c] = i
			}
		}
	}
	for c, i := range at {
		if i < 0 {
			return nil, fmt.Errorf("kite instruments: column %q missing", header[c])
		}
	}
	out := make([]canonical.Raw, 0, 100_000)
	for {
		rec, err := cr.Read()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("kite instruments: %w", err)
		}
		var row [numColumns]string
		for c, i := range at {
			if i < len(rec) {
				row[c] = rec[i]
			}
		}
		if raw, ok := toRaw(&row); ok {
			out = append(out, raw)
		}
	}
}

func toRaw(row *[numColumns]string) (canonical.Raw, bool) {
	exchange, segment, symbol := row[colExchange], row[colSegment], row[colSymbol]
	r := canonical.Raw{
		Ref:      row[colToken],
		Exchange: exchange,
		Symbol:   symbol,
		LotSize:  atoi(row[colLot]),
		TickSize: atof(row[colTick]),
	}
	switch {
	case segment == "INDICES" && (exchange == "NSE" || exchange == "BSE"):
		r.Kind = model.Index
		r.Name = strings.TrimSuffix(symbol, " INDEX")
		r.LotSize = 1
		if short, ok := indexNames[symbol]; ok {
			r.Name = short
		}
	case segment == "NSE" && exchange == "NSE" && row[colType] == "EQ" && !otherSeriesSymbol(symbol) && !strings.HasSuffix(symbol, "INAV"):
		r.Kind = model.Equity
		r.Name = symbol
	case segment == "NFO-FUT" || segment == "BFO-FUT":
		r.Kind = model.Future
	case (segment == "NFO-OPT" || segment == "BFO-OPT") && (row[colType] == "CE" || row[colType] == "PE"):
		r.Kind = model.Option
		r.Strike = atof(row[colStrike])
		r.OptionType = row[colType]
	default:
		return canonical.Raw{}, false
	}
	if r.Kind == model.Future || r.Kind == model.Option {
		r.Name = row[colName]
		r.OnIndex = indexUnderlyings[r.Name]
		if exchange == "BFO" && !r.OnIndex {
			return canonical.Raw{}, false
		}
		t, err := time.Parse(time.DateOnly, row[colExpiry])
		if err != nil {
			return canonical.Raw{}, false
		}
		r.Expiry = t.Format(time.DateOnly)
	}
	if r.Ref == "" || r.Name == "" {
		return canonical.Raw{}, false
	}
	return r, true
}

// otherSeriesSymbol spots NSE series other than EQ (SME, bonds, T2T…): Kite adds a
// two-character series suffix to their symbol, while no EQ listing ends that way.
// ETF iNAV rows (symbol ending INAV) are values, not shares, and are skipped too.
func otherSeriesSymbol(symbol string) bool {
	i := strings.LastIndexByte(symbol, '-')
	return i > 0 && len(symbol)-i-1 == 2
}

// instrumentFile downloads Kite's instrument list once a day and keeps it gzipped on disk.
func (z *Zerodha) instrumentFile(ctx context.Context) (string, error) {
	if err := os.MkdirAll(z.dataDir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(z.dataDir, "zerodha-instruments-"+model.Today()+".csv.gz")
	if _, err := os.Stat(path); err == nil {
		return path, nil
	}
	old, _ := filepath.Glob(filepath.Join(z.dataDir, "zerodha-instruments-*"))
	start := time.Now()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, apiBase+"/instruments", nil)
	z.authorize(req)
	resp, err := (&http.Client{Timeout: instrumentsTimeout}).Do(req)
	if err != nil {
		return "", fmt.Errorf("kite instruments download: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusForbidden {
			z.rejected()
		}
		return "", fmt.Errorf("kite instruments download: HTTP %d", resp.StatusCode)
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
		return "", fmt.Errorf("kite instruments download: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", err
	}
	for _, p := range old {
		os.Remove(p)
	}
	z.log.Info("instrument file downloaded", "mb", n>>20, "took", time.Since(start).Round(time.Millisecond).String())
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
