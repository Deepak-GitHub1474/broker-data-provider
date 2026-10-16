package angel

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/model"
)

const (
	streamURL   = "wss://smartapisocket.angelone.in/smart-stream"
	maxConns    = 3    // Angel allows 3 sockets per client
	perConn     = 1000 // and 1000 tokens per socket
	snapQuote   = 3    // mode with OI, best 5, circuits and 52w
	pingEvery   = 10 * time.Second
	readTimeout = 30 * time.Second
	maxBackoff  = 30 * time.Second
)

type pool struct {
	a     *Angel
	mu    sync.Mutex
	conns [maxConns]*conn
	where map[string]*conn
	full  atomic.Int64
}

type conn struct {
	id   int
	load int
	wake chan struct{}
	up   atomic.Bool

	mu   sync.Mutex
	ws   *websocket.Conn
	refs map[string]struct{}
}

func newPool(a *Angel) *pool {
	p := &pool{a: a, where: map[string]*conn{}}
	for i := range p.conns {
		p.conns[i] = &conn{id: i + 1, wake: make(chan struct{}, 1), refs: map[string]struct{}{}}
	}
	return p
}

func (a *Angel) Subscribe(refs []string)   { a.pool.change(refs, true) }
func (a *Angel) Unsubscribe(refs []string) { a.pool.change(refs, false) }

func (a *Angel) Subscribed() int {
	a.pool.mu.Lock()
	defer a.pool.mu.Unlock()
	return len(a.pool.where)
}

func (a *Angel) Connected() int {
	n := 0
	for _, c := range a.pool.conns {
		if c.up.Load() {
			n++
		}
	}
	return n
}

func (p *pool) change(refs []string, add bool) {
	p.mu.Lock()
	batch := map[*conn][]string{}
	for _, r := range refs {
		c, has := p.where[r]
		switch {
		case add && !has:
			if c = p.leastLoaded(); c == nil {
				p.full.Add(1)
				continue
			}
			p.where[r] = c
			c.load++
		case !add && has:
			delete(p.where, r)
			c.load--
		default:
			continue
		}
		batch[c] = append(batch[c], r)
	}
	p.mu.Unlock()

	if n := p.full.Swap(0); n > 0 {
		p.a.log.Error("all sockets full, tokens not streamed", "dropped", n, "limit", maxConns*perConn)
	}
	for c, rs := range batch {
		c.mu.Lock()
		for _, r := range rs {
			if add {
				c.refs[r] = struct{}{}
			} else {
				delete(c.refs, r)
			}
		}
		if c.ws != nil {
			action := 1
			if !add {
				action = 0
			}
			if err := c.ws.WriteMessage(websocket.TextMessage, request(action, rs)); err != nil {
				p.a.log.Warn("subscribe send failed, will resend on reconnect", "socket", c.id, "err", err)
			}
		}
		c.mu.Unlock()
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
}

func (p *pool) leastLoaded() *conn {
	var best *conn
	for _, c := range p.conns {
		if c.load < perConn && (best == nil || c.load < best.load) {
			best = c
		}
	}
	return best
}

func (a *Angel) Run(ctx context.Context, on broker.OnQuote) error {
	var wg sync.WaitGroup
	for _, c := range a.pool.conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a.keep(ctx, c, on)
		}()
	}
	wg.Wait()
	return ctx.Err()
}

func (a *Angel) keep(ctx context.Context, c *conn, on broker.OnQuote) {
	backoff := time.Second
	// Angel drops sockets opened at the same instant, so stagger them.
	select {
	case <-ctx.Done():
		return
	case <-time.After(time.Duration(c.id-1) * 1500 * time.Millisecond):
	}
	for ctx.Err() == nil {
		c.mu.Lock()
		idle := len(c.refs) == 0
		c.mu.Unlock()
		if idle {
			select {
			case <-ctx.Done():
				return
			case <-c.wake:
				continue
			}
		}
		start := time.Now()
		err := a.stream(ctx, c, on)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			backoff = time.Second
		}
		a.log.Warn("socket closed, reconnecting", "socket", c.id, "err", err, "in", backoff.String())
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (a *Angel) stream(ctx context.Context, c *conn, on broker.OnQuote) error {
	s := a.session()
	h := http.Header{}
	h.Set("Authorization", s.jwt)
	h.Set("x-api-key", a.cfg.APIKey)
	h.Set("x-client-code", a.cfg.ClientID)
	h.Set("x-feed-token", s.feed)
	ws, resp, err := websocket.DefaultDialer.DialContext(ctx, streamURL, h)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusUnauthorized {
			if lerr := a.relogin(ctx); lerr != nil {
				return lerr
			}
		}
		return err
	}
	defer ws.Close()

	c.mu.Lock()
	refs := make([]string, 0, len(c.refs))
	for r := range c.refs {
		refs = append(refs, r)
	}
	err = ws.WriteMessage(websocket.TextMessage, request(1, refs))
	c.ws = ws
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.ws = nil
		c.mu.Unlock()
		c.up.Store(false)
	}()
	if err != nil {
		return err
	}
	c.up.Store(true)
	a.log.Info("socket connected", "socket", c.id, "tokens", len(refs))

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		t := time.NewTicker(pingEvery)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				ws.Close()
				return
			case <-t.C:
				c.mu.Lock()
				ws.WriteMessage(websocket.TextMessage, []byte("ping"))
				c.mu.Unlock()
			}
		}
	}()

	var (
		buf  bytes.Buffer
		ref  = make([]byte, 0, 32)
		q    model.Quote
		book model.Book
	)
	for {
		ws.SetReadDeadline(time.Now().Add(readTimeout))
		kind, r, err := ws.NextReader()
		if err != nil {
			return err
		}
		buf.Reset()
		if _, err := buf.ReadFrom(r); err != nil {
			return err
		}
		if kind == websocket.TextMessage {
			if msg := buf.String(); msg != "pong" {
				a.log.Warn("socket message", "socket", c.id, "text", msg)
				if strings.Contains(msg, "Invalid") || strings.Contains(msg, "Unauthorized") {
					return errors.New(msg)
				}
			}
			continue
		}
		var ok bool
		if ref, ok = decode(buf.Bytes(), &q, &book, ref); ok {
			on(ref, &q)
		}
	}
}

func request(action int, refs []string) []byte {
	byType := map[int][]string{}
	for _, r := range refs {
		ex, tok, _ := strings.Cut(r, "|")
		n, _ := strconv.Atoi(ex)
		byType[n] = append(byType[n], tok)
	}
	type group struct {
		ExchangeType int      `json:"exchangeType"`
		Tokens       []string `json:"tokens"`
	}
	list := make([]group, 0, len(byType))
	for ex, toks := range byType {
		list = append(list, group{ex, toks})
	}
	b, _ := json.Marshal(map[string]any{
		"correlationID": "bd",
		"action":        action,
		"params":        map[string]any{"mode": snapQuote, "tokenList": list},
	})
	return b
}

// Packet layout: github.com/angel-one/smartapi-python SmartApi/smartWebSocketV2.py
func decode(b []byte, q *model.Quote, book *model.Book, ref []byte) ([]byte, bool) {
	if len(b) < 51 {
		return ref, false
	}
	tok := b[2:27]
	if i := bytes.IndexByte(tok, 0); i >= 0 {
		tok = tok[:i]
	}
	ref = strconv.AppendInt(ref[:0], int64(b[1]), 10)
	ref = append(ref, '|')
	ref = append(ref, tok...)

	*q = model.Quote{TS: i64(b, 35)}
	q.Set(model.LTP, i64(b, 43))
	mode := b[0]
	if mode >= 2 && len(b) >= 123 {
		q.Set(model.LTQ, i64(b, 51))
		q.Set(model.ATP, i64(b, 59))
		q.Set(model.Volume, i64(b, 67))
		q.Set(model.TotalBuyQty, int64(f64(b, 75)))
		q.Set(model.TotalSellQty, int64(f64(b, 83)))
		q.Set(model.Open, i64(b, 91))
		q.Set(model.High, i64(b, 99))
		q.Set(model.Low, i64(b, 107))
		q.Set(model.PrevClose, i64(b, 115))
	}
	if mode == snapQuote && len(b) >= 379 {
		if b[1] == 2 || b[1] == 4 { // only F&O has open interest
			q.Set(model.OI, i64(b, 131))
		}
		*book = model.Book{}
		nb, na := 0, 0
		for i := 0; i < 10; i++ {
			lvl := b[147+i*20:]
			l := model.Level{Qty: i64(lvl, 2), Price: i64(lvl, 10), Orders: int64(binary.LittleEndian.Uint16(lvl[18:]))}
			if binary.LittleEndian.Uint16(lvl) == 1 && nb < 5 {
				book.Bids[nb] = l
				nb++
			} else if na < 5 {
				book.Asks[na] = l
				na++
			}
		}
		q.Book = book
		if top := book.Bids[0]; top.Price > 0 {
			q.Set(model.Bid, top.Price)
			q.Set(model.BidQty, top.Qty)
		}
		if top := book.Asks[0]; top.Price > 0 {
			q.Set(model.Ask, top.Price)
			q.Set(model.AskQty, top.Qty)
		}
		setNonZero(q, model.UpperCircuit, i64(b, 347))
		setNonZero(q, model.LowerCircuit, i64(b, 355))
		setNonZero(q, model.High52w, i64(b, 363))
		setNonZero(q, model.Low52w, i64(b, 371))
	}
	return ref, true
}

// setNonZero skips values Angel sends as 0 when it has none.
func setNonZero(q *model.Quote, f model.Field, v int64) {
	if v != 0 {
		q.Set(f, v)
	}
}

func i64(b []byte, at int) int64 { return int64(binary.LittleEndian.Uint64(b[at:])) }

func f64(b []byte, at int) float64 {
	return math.Float64frombits(binary.LittleEndian.Uint64(b[at:]))
}
