// Package canonical is the only place instruments get their names and tokens.
// Broker modules pass raw facts in; every backend sees the same standard out.
package canonical

import (
	"sort"
	"strings"

	"broker-data-provider/internal/model"
)

// Raw is one instrument as a broker describes it. Brokers map only the enums
// (Exchange, Kind, OptionType) and units (rupees, YYYY-MM-DD); names stay as the broker has them.
type Raw struct {
	Ref        string
	Exchange   string
	Kind       string
	OnIndex    bool
	Name       string
	Symbol     string
	Expiry     string
	Strike     float64
	OptionType string
	LotSize    int
	TickSize   float64
}

type Warning struct {
	Issue    string
	Count    int
	Examples []string
}

const maxExamples = 10

var spotExchange = map[string]string{"NFO": "NSE", "BFO": "BSE"}

func Build(raws []Raw) ([]model.Listing, []Warning) {
	out := make([]model.Listing, 0, len(raws))
	seen := make(map[string]struct{}, len(raws))
	indices := map[string]struct{}{}
	var dupes []string
	for i := range raws {
		r := &raws[i]
		in := model.Instrument{
			Exchange:   r.Exchange,
			Kind:       r.Kind,
			Underlying: underlying(r),
			Symbol:     r.Symbol,
			Expiry:     r.Expiry,
			Strike:     r.Strike,
			OptionType: r.OptionType,
			LotSize:    r.LotSize,
			TickSize:   r.TickSize,
		}
		in.Token = model.TokenOf(in.Exchange, in.Kind, in.Underlying, in.Expiry, in.Strike, in.OptionType)
		if _, dup := seen[in.Token]; dup {
			dupes = append(dupes, in.Token)
			continue
		}
		seen[in.Token] = struct{}{}
		if in.Kind == model.Index {
			indices[in.Exchange+":"+in.Underlying] = struct{}{}
		}
		out = append(out, model.Listing{Instrument: in, Ref: r.Ref})
	}

	orphans := map[string]struct{}{}
	for i := range raws {
		r := &raws[i]
		if !r.OnIndex {
			continue
		}
		u := underlying(r)
		if _, ok := indices[spotExchange[r.Exchange]+":"+u]; !ok {
			orphans[r.Exchange+":"+u] = struct{}{}
		}
	}

	var warnings []Warning
	if len(dupes) > 0 {
		warnings = append(warnings, warning("duplicate token skipped", dupes))
	}
	if len(orphans) > 0 {
		names := make([]string, 0, len(orphans))
		for n := range orphans {
			names = append(names, n)
		}
		sort.Strings(names)
		warnings = append(warnings, warning("index F&O with no matching index; add an alias if it should match", names))
	}
	return out, warnings
}

// underlying picks our name: an alias if one exists, else the broker's short name,
// else its symbol when the name is a long description, cleaned for NATS subjects.
func underlying(r *Raw) string {
	for _, label := range []string{r.Symbol, r.Name} {
		if alias, ok := aliases[clean(label)]; ok {
			return alias
		}
	}
	name, symbol := strings.TrimSpace(r.Name), strings.TrimSpace(r.Symbol)
	if r.Kind == model.Index && strings.Contains(name, " ") && symbol != "" && !strings.Contains(symbol, " ") {
		return clean(symbol)
	}
	return clean(name)
}

func clean(label string) string {
	return model.SubjectName(strings.ToUpper(strings.TrimSpace(label)))
}

func warning(issue string, items []string) Warning {
	w := Warning{Issue: issue, Count: len(items)}
	w.Examples = items[:min(len(items), maxExamples)]
	return w
}
