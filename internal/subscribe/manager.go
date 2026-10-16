package subscribe

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"broker-data-provider/internal/config"
	"broker-data-provider/internal/instruments"
	"broker-data-provider/internal/model"
)

const LeaseTTL = 3 * time.Minute

type Subscriber interface {
	Subscribe(refs []string)
	Unsubscribe(refs []string)
}

type Manager struct {
	t   *instruments.Table
	b   Subscriber
	cfg config.Universe
	log *slog.Logger

	mu      sync.Mutex
	base    map[int32]struct{}
	windows map[int32][]*window
	leases  map[int32]time.Time
}

type window struct {
	name   string
	e      *instruments.Expiry
	centre int
	live   map[int32]struct{}
}

func New(t *instruments.Table, b Subscriber, cfg config.Universe, log *slog.Logger) *Manager {
	m := &Manager{
		t: t, b: b, cfg: cfg, log: log,
		base: map[int32]struct{}{}, windows: map[int32][]*window{}, leases: map[int32]time.Time{},
	}
	today := model.Today()
	for _, u := range cfg.OptionUnderlyings {
		c := m.chainFor(u)
		if c == nil || c.Spot < 0 {
			log.Warn("no option chain or spot found, skipped", "underlying", u)
			continue
		}
		n := 0
		for _, e := range c.Expiries {
			if e.Date < today || n == cfg.Expiries {
				continue
			}
			m.windows[c.Spot] = append(m.windows[c.Spot], &window{
				name: c.Exchange + " " + u + " " + e.Date, e: e, centre: -1, live: map[int32]struct{}{},
			})
			n++
		}
	}
	return m
}

func (m *Manager) Spots() []int32 {
	out := make([]int32, 0, len(m.windows))
	for i := range m.windows {
		out = append(out, i)
	}
	return out
}

func (m *Manager) Start() {
	m.mu.Lock()
	defer m.mu.Unlock()
	add := func(token string) {
		if i, ok := m.t.ByToken(token); ok {
			m.base[i] = struct{}{}
		}
	}
	for _, name := range m.cfg.Indices {
		add(model.TokenOf("NSE", model.Index, name, "", 0, ""))
		add(model.TokenOf("BSE", model.Index, name, "", 0, ""))
	}
	for _, i := range m.nearestFutures() {
		m.base[i] = struct{}{}
		if in := m.t.List[i]; in.Exchange == "NFO" {
			add(model.TokenOf("NSE", model.Equity, in.Underlying, "", 0, ""))
		}
	}
	for i := range m.windows {
		m.base[i] = struct{}{}
	}
	m.b.Subscribe(m.refs(m.base))
	m.log.Info("base set subscribed", "tokens", len(m.base), "option_windows", m.windowCount())
}

func (m *Manager) OnSpot(spot int32, ltp int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	price := float64(ltp) / 100
	for _, w := range m.windows[spot] {
		atm := nearest(w.e.Strikes, price)
		if w.centre >= 0 && abs(atm-w.centre) < m.cfg.RecentreAfter {
			continue
		}
		lo := max(0, atm-m.cfg.StrikesEachSide)
		hi := min(len(w.e.Strikes)-1, atm+m.cfg.StrikesEachSide)
		want := make(map[int32]struct{}, 2*(hi-lo+1))
		for j := lo; j <= hi; j++ {
			for _, i := range []int32{w.e.CE[j], w.e.PE[j]} {
				if i >= 0 {
					want[i] = struct{}{}
				}
			}
		}
		old := w.live
		w.live, w.centre = want, atm
		added, removed := m.changes(want, old)
		m.b.Subscribe(m.refs(added))
		m.b.Unsubscribe(m.refs(removed))
		m.log.Info("option window set", "chain", w.name, "spot", price, "atm", w.e.Strikes[atm],
			"from", w.e.Strikes[lo], "to", w.e.Strikes[hi], "added", len(added), "removed", len(removed))
	}
}

func (m *Manager) Lease(tokens []string) (unknown []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	until := time.Now().Add(LeaseTTL)
	fresh := map[int32]struct{}{}
	for _, tok := range tokens {
		i, ok := m.t.ByToken(tok)
		if !ok {
			unknown = append(unknown, tok)
			continue
		}
		if !m.needed(i) {
			fresh[i] = struct{}{}
		}
		m.leases[i] = until
	}
	m.b.Subscribe(m.refs(fresh))
	return unknown
}

func (m *Manager) Sweep(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			m.mu.Lock()
			gone := map[int32]struct{}{}
			for i, until := range m.leases {
				if now.After(until) {
					delete(m.leases, i)
					if !m.needed(i) {
						gone[i] = struct{}{}
					}
				}
			}
			m.b.Unsubscribe(m.refs(gone))
			m.mu.Unlock()
			if len(gone) > 0 {
				m.log.Info("leases expired", "unsubscribed", len(gone))
			}
		}
	}
}

func (m *Manager) needed(i int32) bool {
	if _, ok := m.base[i]; ok {
		return true
	}
	if _, ok := m.leases[i]; ok {
		return true
	}
	for _, ws := range m.windows {
		for _, w := range ws {
			if _, ok := w.live[i]; ok {
				return true
			}
		}
	}
	return false
}

func (m *Manager) changes(want, old map[int32]struct{}) (added, removed map[int32]struct{}) {
	added, removed = map[int32]struct{}{}, map[int32]struct{}{}
	for i := range want {
		if _, ok := old[i]; !ok {
			added[i] = struct{}{}
		}
	}
	for i := range old {
		if _, ok := want[i]; !ok && !m.needed(i) {
			removed[i] = struct{}{}
		}
	}
	return
}

func (m *Manager) chainFor(underlying string) *instruments.Chain {
	for _, ex := range []string{"NFO", "BFO"} {
		if c := m.t.Chain(ex, underlying); c != nil {
			return c
		}
	}
	return nil
}

func (m *Manager) nearestFutures() []int32 {
	today := model.Today()
	best := map[string]int32{}
	for i, in := range m.t.List {
		if in.Kind != model.Future || in.Expiry < today {
			continue
		}
		k := in.Exchange + ":" + in.Underlying
		if j, ok := best[k]; !ok || in.Expiry < m.t.List[j].Expiry {
			best[k] = int32(i)
		}
	}
	out := make([]int32, 0, len(best))
	for _, i := range best {
		out = append(out, i)
	}
	return out
}

func (m *Manager) refs(set map[int32]struct{}) []string {
	out := make([]string, 0, len(set))
	for i := range set {
		out = append(out, m.t.Ref[i])
	}
	return out
}

func (m *Manager) windowCount() int {
	n := 0
	for _, ws := range m.windows {
		n += len(ws)
	}
	return n
}

func nearest(strikes []float64, price float64) int {
	i := sort.SearchFloat64s(strikes, price)
	if i == len(strikes) || (i > 0 && price-strikes[i-1] <= strikes[i]-price) {
		return i - 1
	}
	return i
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}
