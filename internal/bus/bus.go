package bus

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/instruments"
	"broker-data-provider/internal/model"
)

const (
	BarStream = "BARS"
	MetaKV    = "meta"
	maxSearch = 50
	timeout   = 30 * time.Second
)

func Connect(url string, log *slog.Logger) (*nats.Conn, error) {
	return nats.Connect(url,
		nats.Name("broker-data-provider"),
		nats.MaxReconnects(-1),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			log.Warn("nats disconnected", "err", err)
		}),
		nats.ReconnectHandler(func(c *nats.Conn) {
			log.Info("nats reconnected", "url", c.ConnectedUrlRedacted())
		}),
	)
}

func Setup(ctx context.Context, nc *nats.Conn) (jetstream.JetStream, jetstream.KeyValue, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, nil, err
	}
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     BarStream,
		Subjects: []string{"bar.>"},
		MaxAge:   24 * time.Hour,
		Storage:  jetstream.FileStorage,
		Discard:  jetstream.DiscardOld,
	}); err != nil {
		return nil, nil, err
	}
	// Keeps 64 days of FII/DII history.
	kv, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: MetaKV, Storage: jetstream.FileStorage, History: 64})
	return js, kv, err
}

type Handlers struct {
	Table    *instruments.Table
	Live     instruments.Live
	Snapshot func(subject string) []byte
	Lease    func(tokens []string) (unknown []string)
	Depth    func(tokens []string) (unknown []string)
	History  func(ctx context.Context, ref, interval string, from, to time.Time) ([]model.Candle, error)
	Bars     *Bars
}

func Serve(nc *nats.Conn, h Handlers) (stop func(), err error) {
	routes := map[string]nats.MsgHandler{
		"snap.>": func(m *nats.Msg) {
			raw := h.Snapshot("md." + strings.TrimPrefix(m.Subject, "snap."))
			m.Respond(append(append([]byte(`{"ok":true,"data":`), raw...), '}'))
		},
		"ctl.subscribe": func(m *nats.Msg) {
			var req struct {
				Tokens []string `json:"tokens"`
			}
			if !decode(m, &req) {
				return
			}
			unknown := h.Lease(req.Tokens)
			ok(m, map[string]any{"leased": len(req.Tokens) - len(unknown), "unknown": unknown, "lease_seconds": 180})
		},
		"ctl.depth": func(m *nats.Msg) {
			var req struct {
				Tokens []string `json:"tokens"`
			}
			if !decode(m, &req) {
				return
			}
			unknown := h.Depth(req.Tokens)
			ok(m, map[string]any{"leased": len(req.Tokens) - len(unknown), "unknown": unknown, "lease_seconds": 180})
		},
		"ref.search": func(m *nats.Msg) {
			var req struct {
				Q     string `json:"q"`
				Limit int    `json:"limit"`
			}
			if !decode(m, &req) {
				return
			}
			if req.Limit <= 0 || req.Limit > maxSearch {
				req.Limit = maxSearch
			}
			ok(m, h.Table.Search(req.Q, req.Limit, h.Live, model.Today()))
		},
		"ref.chains": func(m *nats.Msg) {
			ok(m, h.Table.ChainRefs())
		},
		"ref.chain": func(m *nats.Msg) {
			var req struct {
				Exchange   string `json:"exchange"`
				Underlying string `json:"underlying"`
			}
			if !decode(m, &req) {
				return
			}
			v := h.Table.ChainView(req.Exchange, strings.ToUpper(req.Underlying), model.Today())
			if v == nil {
				fail(m, "CHAIN_NOT_FOUND", "no option chain for "+req.Exchange+" "+req.Underlying)
				return
			}
			ok(m, v)
		},
		"ref.history": func(m *nats.Msg) {
			var req struct {
				Token    string `json:"token"`
				Interval string `json:"interval"`
				From     string `json:"from"`
				To       string `json:"to"`
			}
			if !decode(m, &req) {
				return
			}
			i, found := h.Table.ByToken(req.Token)
			if !found {
				fail(m, "UNKNOWN_TOKEN", "no instrument "+req.Token)
				return
			}
			from, ferr := parseTime(req.From, false)
			to, terr := parseTime(req.To, true)
			if ferr != nil || terr != nil {
				fail(m, "BAD_REQUEST", "from/to must be YYYY-MM-DD or YYYY-MM-DD HH:MM (IST)")
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			candles, err := h.History(ctx, h.Table.Ref[i], req.Interval, from, to)
			switch {
			case errors.Is(err, broker.ErrBadRequest):
				fail(m, "BAD_REQUEST", err.Error())
			case err != nil:
				fail(m, "HISTORY_FAILED", err.Error())
			default:
				ok(m, candles)
			}
		},
		"ref.bars": func(m *nats.Msg) {
			var req struct {
				Subject  string `json:"subject"`
				Prefix   string `json:"prefix"`
				Interval int    `json:"interval"`
				Minutes  int    `json:"minutes"`
			}
			if !decode(m, &req) {
				return
			}
			if req.Subject == "" || strings.ContainsAny(req.Subject, "*> ") {
				fail(m, "BAD_REQUEST", "subject must be one underlying, e.g. NFO.NIFTY")
				return
			}
			req.Interval = min(max(req.Interval, 1), 60)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				defer cancel()
				bars, err := h.Bars.Today(ctx, req.Subject, req.Prefix, req.Interval, max(req.Minutes, 0))
				if err != nil {
					fail(m, "BARS_FAILED", err.Error())
					return
				}
				ok(m, bars)
			}()
		},
		"ref.instruments": func(m *nats.Msg) {
			var req struct {
				Tokens []string `json:"tokens"`
			}
			if !decode(m, &req) {
				return
			}
			out := make([]model.Instrument, 0, len(req.Tokens))
			for _, tok := range req.Tokens {
				if i, found := h.Table.ByToken(tok); found {
					out = append(out, h.Table.List[i])
				}
			}
			ok(m, out)
		},
	}
	var subs []*nats.Subscription
	stop = func() {
		for _, s := range subs {
			s.Unsubscribe()
		}
	}
	for subject, handler := range routes {
		s, err := nc.Subscribe(subject, handler)
		if err != nil {
			stop()
			return nil, err
		}
		subs = append(subs, s)
	}
	return stop, nil
}

// parseTime reads an IST date or date-time; a bare 'to' date means the end of that day.
func parseTime(s string, end bool) (time.Time, error) {
	if s == "" && end {
		return time.Now(), nil
	}
	if t, err := time.ParseInLocation("2006-01-02 15:04", s, model.IST); err == nil {
		return t, nil
	}
	t, err := time.ParseInLocation(time.DateOnly, s, model.IST)
	if end {
		t = t.Add(24*time.Hour - time.Minute)
	}
	return t, err
}

func decode(m *nats.Msg, v any) bool {
	if len(m.Data) == 0 {
		return true
	}
	if err := json.Unmarshal(m.Data, v); err != nil {
		fail(m, "BAD_REQUEST", "request body is not valid JSON: "+err.Error())
		return false
	}
	return true
}

func ok(m *nats.Msg, data any) {
	b, _ := json.Marshal(map[string]any{"ok": true, "data": data})
	m.Respond(b)
}

func fail(m *nats.Msg, code, message string) {
	b, _ := json.Marshal(map[string]any{"ok": false, "error": map[string]string{"code": code, "message": message}})
	m.Respond(b)
}
