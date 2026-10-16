package instruments

import (
	"fmt"
	"sort"
	"strings"

	"broker-data-provider/internal/model"
)

type Table struct {
	List       []model.Instrument
	Subject    []string
	BarSubject []string
	Ref        []string
	search     []string

	byRef       map[string]int32
	underlyings map[string]struct{}
	byToken     map[string]int32
	bySubject   map[string][]int32
	Chains      []*Chain
}

type Chain struct {
	Exchange   string
	Underlying string
	Spot       int32
	Expiries   []*Expiry
}

type Expiry struct {
	Date    string
	Strikes []float64
	CE, PE  []int32
}

var spotExchange = map[string]string{"NFO": "NSE", "BFO": "BSE"}

func Build(listings []model.Listing) (*Table, error) {
	t := &Table{
		List:        make([]model.Instrument, len(listings)),
		Subject:     make([]string, len(listings)),
		BarSubject:  make([]string, len(listings)),
		Ref:         make([]string, len(listings)),
		byRef:       make(map[string]int32, len(listings)),
		underlyings: map[string]struct{}{},
		byToken:     make(map[string]int32, len(listings)),
		bySubject:   map[string][]int32{},
	}
	type chainKey struct{ exchange, underlying string }
	chains := map[chainKey]map[string]*Expiry{}
	for i, l := range listings {
		idx := int32(i)
		if prev, dup := t.byToken[l.Token]; dup {
			return nil, fmt.Errorf("duplicate token %s (broker ids %s and %s)", l.Token, t.Ref[prev], l.Ref)
		}
		t.List[i] = l.Instrument
		t.Ref[i] = l.Ref
		t.Subject[i] = "md." + l.Exchange + "." + l.Underlying
		t.BarSubject[i] = "bar." + l.Exchange + "." + l.Underlying
		t.byToken[l.Token] = idx
		t.byRef[l.Ref] = idx
		t.underlyings[l.Underlying] = struct{}{}
		t.bySubject[t.Subject[i]] = append(t.bySubject[t.Subject[i]], idx)
		if l.Kind == model.Option {
			k := chainKey{l.Exchange, l.Underlying}
			if chains[k] == nil {
				chains[k] = map[string]*Expiry{}
			}
			e := chains[k][l.Expiry]
			if e == nil {
				e = &Expiry{Date: l.Expiry}
				chains[k][l.Expiry] = e
			}
			e.Strikes = append(e.Strikes, l.Strike)
		}
	}
	for k, exps := range chains {
		c := &Chain{Exchange: k.exchange, Underlying: k.underlying, Spot: -1}
		for _, kind := range []string{model.Index, model.Equity} {
			if i, ok := t.byToken[model.TokenOf(spotExchange[k.exchange], kind, k.underlying, "", 0, "")]; ok {
				c.Spot = i
			}
		}
		for _, e := range exps {
			e.Strikes = uniqueSorted(e.Strikes)
			e.CE = make([]int32, len(e.Strikes))
			e.PE = make([]int32, len(e.Strikes))
			for j, s := range e.Strikes {
				e.CE[j] = t.lookup(model.TokenOf(k.exchange, model.Option, k.underlying, e.Date, s, "CE"))
				e.PE[j] = t.lookup(model.TokenOf(k.exchange, model.Option, k.underlying, e.Date, s, "PE"))
			}
			c.Expiries = append(c.Expiries, e)
		}
		sort.Slice(c.Expiries, func(a, b int) bool { return c.Expiries[a].Date < c.Expiries[b].Date })
		t.Chains = append(t.Chains, c)
	}
	return t, nil
}

func (t *Table) ByRef(ref []byte) (int32, bool) {
	i, ok := t.byRef[string(ref)]
	return i, ok
}

func (t *Table) ByToken(token string) (int32, bool) {
	i, ok := t.byToken[token]
	return i, ok
}

func (t *Table) InSubject(subject string) []int32 {
	prefix, all := strings.CutSuffix(subject, ">")
	if !all {
		return t.bySubject[subject]
	}
	var out []int32
	for s, idx := range t.bySubject {
		if strings.HasPrefix(s, prefix) {
			out = append(out, idx...)
		}
	}
	return out
}

func (t *Table) Chain(exchange, underlying string) *Chain {
	for _, c := range t.Chains {
		if c.Exchange == exchange && c.Underlying == underlying {
			return c
		}
	}
	return nil
}

func (t *Table) lookup(token string) int32 {
	if i, ok := t.byToken[token]; ok {
		return i
	}
	return -1
}

func uniqueSorted(s []float64) []float64 {
	sort.Float64s(s)
	out := s[:0]
	for _, v := range s {
		if len(out) == 0 || v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}
