package zerodha

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/model"
)

const (
	streamURL   = "wss://ws.kite.trade"
	maxConns    = 3    // Kite allows 3 sockets per API key
	perConn     = 3000 // and 3000 instruments per socket
	readTimeout = 30 * time.Second
	maxBackoff  = 30 * time.Second
	// Kite segments live in the low byte of the instrument token.
	segNFO = 2
	segBFO = 6
)

type pool struct {
	z     *Zerodha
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

func newPool(z *Zerodha) *pool {
	p := &pool{z: z, where: map[string]*conn{}}
	for i := range p.conns {
		p.conns[i] = &conn{id: i + 1, wake: make(chan struct{}, 1), refs: map[string]struct{}{}}
	}
	return p
}

func (z *Zerodha) Subscribe(refs []string)   { z.pool.change(refs, true) }
func (z *Zerodha) Unsubscribe(refs []string) { z.pool.change(refs, false) }

func (z *Zerodha) Subscribed() int {
	z.pool.mu.Lock()
	defer z.pool.mu.Unlock()
	return len(z.pool.where)
}

func (z *Zerodha) Connected() int {
	n := 0
	for _, c := range z.pool.conns {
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
		p.z.log.Error("all sockets full, tokens not streamed", "dropped", n, "limit", maxConns*perConn)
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
			if err := send(c.ws, rs, add); err != nil {
				p.z.log.Warn("subscribe send failed, will resend on reconnect", "socket", c.id, "err", err)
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

func (z *Zerodha) Run(ctx context.Context, on broker.OnQuote) error {
	var wg sync.WaitGroup
	for _, c := range z.pool.conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			z.keep(ctx, c, on)
		}()
	}
	wg.Wait()
	return ctx.Err()
}

func (z *Zerodha) keep(ctx context.Context, c *conn, on broker.OnQuote) {
	backoff := time.Second
	select {
	case <-ctx.Done():
		return
	case <-time.After(time.Duration(c.id-1) * time.Second):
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
		if z.accessToken() == "" {
			if err := z.Login(ctx); err != nil {
				return
			}
		}
		start := time.Now()
		err := z.stream(ctx, c, on)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			backoff = time.Second
		}
		z.log.Warn("socket closed, reconnecting", "socket", c.id, "err", err, "in", backoff.String())
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (z *Zerodha) stream(ctx context.Context, c *conn, on broker.OnQuote) error {
	q := url.Values{"api_key": {z.keys.APIKey}, "access_token": {z.accessToken()}}
	h := http.Header{"X-Kite-Version": {apiVersion}}
	ws, resp, err := websocket.DefaultDialer.DialContext(ctx, streamURL+"?"+q.Encode(), h)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusForbidden {
			z.rejected()
		}
		return err
	}
	defer ws.Close()

	c.mu.Lock()
	refs := make([]string, 0, len(c.refs))
	for r := range c.refs {
		refs = append(refs, r)
	}
	err = send(ws, refs, true)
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
	z.log.Info("socket connected", "socket", c.id, "tokens", len(refs))

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		<-ctx.Done()
		ws.Close()
	}()

	var (
		buf  bytes.Buffer
		ref  = make([]byte, 0, 16)
		qt   model.Quote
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
			var msg struct {
				Type string `json:"type"`
				Data any    `json:"data"`
			}
			if json.Unmarshal(buf.Bytes(), &msg) == nil && msg.Type == "error" {
				z.log.Warn("socket message", "socket", c.id, "error", msg.Data)
			}
			continue
		}
		eachPacket(buf.Bytes(), func(p []byte) {
			var ok bool
			if ref, ok = decode(p, &qt, &book, ref); ok {
				on(ref, &qt)
			}
		})
	}
}

// send subscribes (in full mode) or unsubscribes Kite instrument tokens.
func send(ws *websocket.Conn, refs []string, add bool) error {
	if len(refs) == 0 {
		return nil
	}
	tokens := make([]uint32, 0, len(refs))
	for _, r := range refs {
		if n, err := strconv.ParseUint(r, 10, 32); err == nil {
			tokens = append(tokens, uint32(n))
		}
	}
	if !add {
		return ws.WriteJSON(map[string]any{"a": "unsubscribe", "v": tokens})
	}
	if err := ws.WriteJSON(map[string]any{"a": "subscribe", "v": tokens}); err != nil {
		return err
	}
	return ws.WriteJSON(map[string]any{"a": "mode", "v": []any{"full", tokens}})
}

var errShort = errors.New("short frame")

// eachPacket splits a Kite frame: a 2-byte packet count, then each packet behind its 2-byte length.
// A 1-byte frame is Kite's heartbeat and carries no packets.
func eachPacket(frame []byte, fn func([]byte)) error {
	if len(frame) < 2 {
		return nil
	}
	n := int(binary.BigEndian.Uint16(frame))
	at := 2
	for i := 0; i < n; i++ {
		if at+2 > len(frame) {
			return errShort
		}
		size := int(binary.BigEndian.Uint16(frame[at:]))
		at += 2
		if at+size > len(frame) {
			return errShort
		}
		fn(frame[at : at+size])
		at += size
	}
	return nil
}

// decode reads one Kite packet into q. Prices arrive in paise, as the quote model keeps them.
// Layouts: https://kite.trade/docs/connect/v3/websocket/#message-structure
func decode(p []byte, q *model.Quote, book *model.Book, ref []byte) ([]byte, bool) {
	if len(p) < 8 {
		return ref, false
	}
	token := binary.BigEndian.Uint32(p)
	ref = strconv.AppendUint(ref[:0], uint64(token), 10)
	*q = model.Quote{}
	q.Set(model.LTP, u32(p, 4))
	switch len(p) {
	case 28, 32: // index
		q.Set(model.High, u32(p, 8))
		q.Set(model.Low, u32(p, 12))
		q.Set(model.Open, u32(p, 16))
		q.Set(model.PrevClose, u32(p, 20))
		if len(p) == 32 {
			q.TS = u32(p, 28) * 1000
		}
	case 44, 184: // quote, full
		q.Set(model.LTQ, u32(p, 8))
		q.Set(model.ATP, u32(p, 12))
		q.Set(model.Volume, u32(p, 16))
		q.Set(model.TotalBuyQty, u32(p, 20))
		q.Set(model.TotalSellQty, u32(p, 24))
		q.Set(model.Open, u32(p, 28))
		q.Set(model.High, u32(p, 32))
		q.Set(model.Low, u32(p, 36))
		q.Set(model.PrevClose, u32(p, 40))
		if len(p) == 184 {
			if seg := token & 0xff; seg == segNFO || seg == segBFO {
				q.Set(model.OI, u32(p, 48))
			}
			q.TS = u32(p, 60) * 1000
			*book = model.Book{}
			for i := 0; i < 10; i++ {
				at := 64 + i*12
				l := model.Level{Qty: u32(p, at), Price: u32(p, at+4), Orders: int64(binary.BigEndian.Uint16(p[at+8:]))}
				if i < 5 {
					book.Bids[i] = l
				} else {
					book.Asks[i-5] = l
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
		}
	case 8: // ltp only
	default:
		return ref, false
	}
	if q.TS == 0 {
		q.TS = time.Now().UnixMilli()
	}
	return ref, true
}

func u32(b []byte, at int) int64 { return int64(binary.BigEndian.Uint32(b[at:])) }
