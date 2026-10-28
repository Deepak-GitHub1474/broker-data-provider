package instruments

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"broker-data-provider/internal/model"
)

var kindOrder = map[string]int{model.Index: 0, model.Equity: 1, model.Future: 2, model.Option: 3}

var months = map[string]time.Month{
	"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
	"JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
	"JANUARY": 1, "FEBRUARY": 2, "MARCH": 3, "APRIL": 4, "JUNE": 6, "JULY": 7,
	"AUGUST": 8, "SEPTEMBER": 9, "OCTOBER": 10, "NOVEMBER": 11, "DECEMBER": 12,
}

// Live gives search the latest price and traded value, so it can rank by moneyness and liquidity.
type Live interface {
	LTP(idx int32) float64
	Turnover(idx int32) float64
}

// Phrases people type for an underlying; matched on whole words.
var phrases = []struct{ words, name string }{
	{"NIFTY NEXT 50", "NIFTYNXT50"},
	{"NIFTY BANK", "BANKNIFTY"},
	{"BANK NIFTY", "BANKNIFTY"},
	{"FIN NIFTY", "FINNIFTY"},
	{"NIFTY FIN", "FINNIFTY"},
	{"MIDCAP NIFTY", "MIDCPNIFTY"},
	{"NIFTY MIDCAP", "MIDCPNIFTY"},
	{"SENSEX 50", "SENSEX50"},
	{"NIFTY 50", "NIFTY"},
}

// words splits the query into upper-case words, also splitting letter/digit runs
// (NIFTY23000CE) unless the run is a known underlying name such as 360ONE.
func (t *Table) words(q string) []string {
	text := " " + strings.Join(strings.Fields(strings.ToUpper(q)), " ") + " "
	for _, p := range phrases {
		text = strings.ReplaceAll(text, " "+p.words+" ", " "+p.name+" ")
	}
	var out []string
	for _, w := range strings.Fields(text) {
		if _, known := t.underlyings[w]; known || !mixed(w) {
			out = append(out, w)
			continue
		}
		start := 0
		for i := 1; i < len(w); i++ {
			if isDigit(w[i]) != isDigit(w[i-1]) && w[i] != '.' && w[i-1] != '.' {
				out = append(out, w[start:i])
				start = i
			}
		}
		out = append(out, w[start:])
	}
	return out
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func mixed(w string) bool {
	digits := strings.IndexFunc(w, func(r rune) bool { return r >= '0' && r <= '9' }) >= 0
	letters := strings.IndexFunc(w, func(r rune) bool { return r >= 'A' && r <= 'Z' }) >= 0
	return digits && letters
}

type query struct {
	names      []string
	strike     float64
	strikeText string
	optionType string
	future     bool
	month      time.Month
	day        int
}

func parseQuery(words []string) query {
	var out query
	for i, w := range words {
		if m, ok := months[w]; ok {
			out.month = m
			continue
		}
		switch w {
		case "CE", "CALL", "CALLS":
			out.optionType = "CE"
			continue
		case "PE", "PUT", "PUTS":
			out.optionType = "PE"
			continue
		case "FUT", "FUTURE", "FUTURES":
			out.future = true
			continue
		}
		if n, err := strconv.ParseFloat(w, 64); err == nil && n > 0 {
			nextIsMonth := i+1 < len(words) && months[words[i+1]] != 0
			prevIsMonth := i > 0 && months[words[i-1]] != 0
			if n <= 31 && n == float64(int(n)) && (nextIsMonth || prevIsMonth) {
				out.day = int(n)
			} else {
				out.strike, out.strikeText = n, w
			}
			continue
		}
		out.names = append(out.names, w)
	}
	return out
}

type hit struct {
	idx       int32
	name      int
	prefix    int
	kind      int
	stock     int
	partial   int
	distance  float64
	expiry    string
	gap       float64
	putSecond int
	turnover  float64
}

// Search understands strikes (a number also matches strikes it starts, as typed), CE/PE, FUT,
// months and expiry days. Ranking: exact name, kind, index before stock underlyings, exact
// strike, closeness to the money, nearest expiry, CE before PE, traded value, prefix over contains.
func (t *Table) Search(q string, limit int, live Live, today string) []model.Instrument {
	p := parseQuery(t.words(q))
	if len(p.names) == 0 && p.strike == 0 {
		return nil
	}
	derivative := p.strike > 0 || p.optionType != "" || p.future || p.month != 0
	indexUnderlying := map[string]bool{}
	isIndex := func(in *model.Instrument) bool {
		key := in.Exchange + ":" + in.Underlying
		v, ok := indexUnderlying[key]
		if !ok {
			ex := in.Exchange
			if spot, derived := spotExchange[ex]; derived {
				ex = spot
			}
			_, v = t.byToken[model.TokenOf(ex, model.Index, in.Underlying, "", 0, "")]
			indexUnderlying[key] = v
		}
		return v
	}
	spots := map[string]float64{}
	spotOf := func(in *model.Instrument) float64 {
		key := in.Exchange + ":" + in.Underlying
		if v, ok := spots[key]; ok {
			return v
		}
		v := 0.0
		if c := t.Chain(in.Exchange, in.Underlying); c != nil && c.Spot >= 0 {
			v = live.LTP(c.Spot)
		} else if i, ok := t.byToken[model.TokenOf(spotExchange[in.Exchange], model.Equity, in.Underlying, "", 0, "")]; ok {
			v = live.LTP(i)
		}
		spots[key] = v
		return v
	}

	var hits []hit
	for i := range t.List {
		in := &t.List[i]
		if in.Expiry != "" && in.Expiry < today {
			continue
		}
		score, ok := nameScore(in.Underlying, p.names)
		if !ok || !wanted(in, p, derivative) {
			continue
		}
		h := hit{idx: int32(i), name: min(score, 1), prefix: score, kind: kindOrder[in.Kind], expiry: in.Expiry, distance: 1}
		if !isIndex(in) {
			h.stock = 1
		}
		if p.strike > 0 && in.Strike != p.strike {
			h.partial = 1
		}
		if in.Kind == model.Option {
			if spot := spotOf(in); spot > 0 {
				h.gap = math.Abs(in.Strike - spot)
				if p.strike > 0 {
					h.distance = h.gap / spot
				}
			}
			if in.OptionType == "PE" {
				h.putSecond = 1
			}
		}
		if in.Kind == model.Equity || in.Kind == model.Future {
			h.turnover = live.Turnover(int32(i))
		}
		hits = append(hits, h)
	}

	sort.Slice(hits, func(a, b int) bool {
		x, y := &hits[a], &hits[b]
		switch {
		case x.name != y.name:
			return x.name < y.name
		case x.kind != y.kind:
			return x.kind < y.kind
		case x.stock != y.stock:
			return x.stock < y.stock
		case x.partial != y.partial:
			return x.partial < y.partial
		case x.distance != y.distance:
			return x.distance < y.distance
		case x.expiry != y.expiry:
			return x.expiry < y.expiry
		case x.gap != y.gap:
			return x.gap < y.gap
		case x.putSecond != y.putSecond:
			return x.putSecond < y.putSecond
		case x.turnover != y.turnover:
			return x.turnover > y.turnover
		case x.prefix != y.prefix:
			return x.prefix < y.prefix
		}
		return t.List[x.idx].Token < t.List[y.idx].Token
	})
	optionRoom := limit
	if !derivative {
		optionRoom = max(1, limit/3)
	}
	out := make([]model.Instrument, 0, min(limit, len(hits)))
	for _, h := range hits {
		if len(out) == limit {
			break
		}
		in := t.List[h.idx]
		if in.Kind == model.Option {
			if optionRoom == 0 {
				continue
			}
			optionRoom--
		}
		out = append(out, in)
	}
	return out
}

// nameScore: 0 exact underlying, 1 prefix, 2 contains; every name word must match.
func nameScore(underlying string, names []string) (int, bool) {
	score := 0
	for _, w := range names {
		switch {
		case underlying == w:
		case strings.HasPrefix(underlying, w):
			score = max(score, 1)
		case strings.Contains(underlying, w):
			score = max(score, 2)
		default:
			return 0, false
		}
	}
	return score, true
}

func wanted(in *model.Instrument, p query, derivative bool) bool {
	if derivative && in.Kind != model.Option && in.Kind != model.Future {
		return false
	}
	if (p.strike > 0 || p.optionType != "") && in.Kind != model.Option {
		return false
	}
	if p.future && in.Kind != model.Future {
		return false
	}
	if p.strike > 0 && in.Strike != p.strike &&
		!strings.HasPrefix(strconv.FormatFloat(in.Strike, 'f', -1, 64), p.strikeText) {
		return false
	}
	if p.optionType != "" && in.OptionType != p.optionType {
		return false
	}
	if p.month != 0 || p.day != 0 {
		e, err := time.Parse(time.DateOnly, in.Expiry)
		if err != nil || (p.month != 0 && e.Month() != p.month) || (p.day != 0 && e.Day() != p.day) {
			return false
		}
	}
	return true
}

type ChainView struct {
	Exchange   string       `json:"exchange"`
	Underlying string       `json:"underlying"`
	Spot       string       `json:"spot,omitempty"`
	Expiries   []ExpiryView `json:"expiries"`
}

type ExpiryView struct {
	Date    string    `json:"date"`
	LotSize int       `json:"lot_size"`
	Strikes []float64 `json:"strikes"`
}

func (t *Table) ChainView(exchange, underlying, today string) *ChainView {
	c := t.Chain(exchange, underlying)
	if c == nil {
		return nil
	}
	v := &ChainView{Exchange: exchange, Underlying: underlying}
	if c.Spot >= 0 {
		v.Spot = t.List[c.Spot].Token
	}
	for _, e := range c.Expiries {
		if e.Date < today {
			continue
		}
		lot := 0
		for _, i := range append(append([]int32{}, e.CE...), e.PE...) {
			if i >= 0 {
				lot = t.List[i].LotSize
				break
			}
		}
		v.Expiries = append(v.Expiries, ExpiryView{Date: e.Date, LotSize: lot, Strikes: e.Strikes})
	}
	return v
}

type ChainRef struct {
	Exchange   string `json:"exchange"`
	Underlying string `json:"underlying"`
	Spot       string `json:"spot"`
}

// ChainRefs lists every option chain that has a spot instrument, sorted by name.
func (t *Table) ChainRefs() []ChainRef {
	out := make([]ChainRef, 0, len(t.Chains))
	for _, c := range t.Chains {
		if c.Spot >= 0 {
			out = append(out, ChainRef{Exchange: c.Exchange, Underlying: c.Underlying, Spot: t.List[c.Spot].Token})
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Underlying < out[b].Underlying })
	return out
}
