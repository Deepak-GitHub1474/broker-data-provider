package instruments

import (
	"sort"
	"strings"

	"broker-data-provider/internal/model"
)

var kindOrder = map[string]int{model.Index: 0, model.Equity: 1, model.Future: 2, model.Option: 3}

func (t *Table) Search(q string, limit int) []model.Instrument {
	words := strings.Fields(strings.ToUpper(q))
	if len(words) == 0 {
		return nil
	}
	var hits []int32
	for i, s := range t.search {
		if containsAll(s, words) {
			hits = append(hits, int32(i))
		}
	}
	sort.Slice(hits, func(a, b int) bool {
		x, y := &t.List[hits[a]], &t.List[hits[b]]
		if kindOrder[x.Kind] != kindOrder[y.Kind] {
			return kindOrder[x.Kind] < kindOrder[y.Kind]
		}
		if exact(x, words[0]) != exact(y, words[0]) {
			return exact(x, words[0])
		}
		if x.Expiry != y.Expiry {
			return x.Expiry < y.Expiry
		}
		if x.Strike != y.Strike {
			return x.Strike < y.Strike
		}
		return x.Token < y.Token
	})
	out := make([]model.Instrument, 0, min(limit, len(hits)))
	for _, i := range hits[:min(limit, len(hits))] {
		out = append(out, t.List[i])
	}
	return out
}

func containsAll(s string, words []string) bool {
	for _, w := range words {
		if !strings.Contains(s, w) {
			return false
		}
	}
	return true
}

func exact(in *model.Instrument, word string) bool { return in.Underlying == word }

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
