package upstox

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/model"
)

const (
	authorizeURL = apiBase + "/v3/feed/market-data-feed/authorize"
	maxConns     = 2    // Upstox allows 2 market data sockets per user
	perConn      = 1000 // 2 x 1000 stays within the 2000 full-mode keys Upstox allows
	pingEvery    = 10 * time.Second
	readTimeout  = 30 * time.Second
	maxBackoff   = 30 * time.Second
)

type pool struct {
	u     *Upstox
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

func newPool(u *Upstox) *pool {
	p := &pool{u: u, where: map[string]*conn{}}
	for i := range p.conns {
		p.conns[i] = &conn{id: i + 1, wake: make(chan struct{}, 1), refs: map[string]struct{}{}}
	}
	return p
}

func (u *Upstox) Subscribe(refs []string)   { u.pool.change(refs, true) }
func (u *Upstox) Unsubscribe(refs []string) { u.pool.change(refs, false) }

func (u *Upstox) Subscribed() int {
	u.pool.mu.Lock()
	defer u.pool.mu.Unlock()
	return len(u.pool.where)
}

func (u *Upstox) Connected() int {
	n := 0
	for _, c := range u.pool.conns {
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
		p.u.log.Error("all sockets full, tokens not streamed", "dropped", n, "limit", maxConns*perConn)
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
				p.u.log.Warn("subscribe send failed, will resend on reconnect", "socket", c.id, "err", err)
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

func (u *Upstox) Run(ctx context.Context, on broker.OnQuote) error {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		u.keepExtras(ctx, on)
	}()
	for _, c := range u.pool.conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u.keep(ctx, c, on)
		}()
	}
	wg.Wait()
	return ctx.Err()
}

func (u *Upstox) keep(ctx context.Context, c *conn, on broker.OnQuote) {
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
		if u.accessToken() == "" {
			if err := u.Login(ctx); err != nil {
				return
			}
		}
		start := time.Now()
		err := u.stream(ctx, c, on)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			backoff = time.Second
		}
		u.log.Warn("socket closed, reconnecting", "socket", c.id, "err", err, "in", backoff.String())
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// feedURL asks Upstox for a one-time socket address for this connection.
func (u *Upstox) feedURL(ctx context.Context) (string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, authorizeURL, nil)
	u.authorize(req)
	var out struct {
		Data struct {
			URI string `json:"authorized_redirect_uri"`
		} `json:"data"`
	}
	if err := call(u.http, req, &out); err != nil {
		if ae, ok := err.(*apiError); ok && ae.tokenRejected() {
			u.rejected()
		}
		return "", err
	}
	if out.Data.URI == "" {
		return "", fmt.Errorf("upstox feed authorize: no socket address in reply")
	}
	return out.Data.URI, nil
}

func (u *Upstox) stream(ctx context.Context, c *conn, on broker.OnQuote) error {
	addr, err := u.feedURL(ctx)
	if err != nil {
		return err
	}
	ws, _, err := websocket.DefaultDialer.DialContext(ctx, addr, nil)
	if err != nil {
		return err
	}
	defer ws.Close()
	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(readTimeout))
	})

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
	u.log.Info("socket connected", "socket", c.id, "tokens", len(refs))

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
				ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
				c.mu.Unlock()
			}
		}
	}()

	var (
		buf  bytes.Buffer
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
		if kind != websocket.BinaryMessage {
			u.log.Warn("socket message", "socket", c.id, "text", buf.String())
			continue
		}
		if err := eachFeed(buf.Bytes(), func(ref, feed []byte) {
			if decode(ref, feed, &q, &book) {
				u.ranges.widen(ref, &q)
				on(ref, &q)
			}
		}); err != nil {
			u.log.Warn("unreadable feed message skipped", "socket", c.id, "err", err)
		}
	}
}

// send subscribes (full mode, 5-level depth) or unsubscribes instrument keys; Upstox
// takes these requests as binary frames.
func send(ws *websocket.Conn, refs []string, add bool) error {
	if len(refs) == 0 {
		return nil
	}
	var id [8]byte
	rand.Read(id[:])
	method, data := "unsub", map[string]any{"instrumentKeys": refs}
	if add {
		method, data["mode"] = "sub", "full"
	}
	b, _ := json.Marshal(map[string]any{"guid": hex.EncodeToString(id[:]), "method": method, "data": data})
	return ws.WriteMessage(websocket.BinaryMessage, b)
}

// eachFeed walks FeedResponse.feeds (field 2), a map of instrument key to Feed.
func eachFeed(msg []byte, fn func(ref, feed []byte)) error {
	p := pb{b: msg}
	for {
		field, wire, ok := p.next()
		if !ok {
			return p.err
		}
		if field != 2 || wire != wireBytes {
			p.skip(wire)
			continue
		}
		entry := pb{b: p.bytes()}
		var ref, feed []byte
		for {
			f, w, ok := entry.next()
			if !ok {
				break
			}
			switch {
			case f == 1 && w == wireBytes:
				ref = entry.bytes()
			case f == 2 && w == wireBytes:
				feed = entry.bytes()
			default:
				entry.skip(w)
			}
		}
		if entry.err != nil {
			return entry.err
		}
		if len(ref) > 0 && feed != nil {
			fn(ref, feed)
		}
	}
}

// decode reads one Feed into q. Upstox sends rupees as doubles; the quote model keeps paise.
func decode(ref, feed []byte, q *model.Quote, book *model.Book) bool {
	*q = model.Quote{}
	fno := bytes.HasPrefix(ref, []byte("NSE_FO|")) || bytes.HasPrefix(ref, []byte("BSE_FO|"))
	p := pb{b: feed}
	for {
		field, wire, ok := p.next()
		if !ok {
			break
		}
		if wire != wireBytes {
			p.skip(wire)
			continue
		}
		body := p.bytes()
		switch field {
		case 1:
			ltpc(body, q)
		case 2:
			fullFeed(body, q, book, fno)
		case 3:
			firstLevel(body, q, fno)
		}
	}
	if p.err != nil || !q.Have.Has(model.LTP) {
		return false
	}
	if q.TS == 0 {
		q.TS = time.Now().UnixMilli()
	}
	return true
}

func ltpc(b []byte, q *model.Quote) {
	p := pb{b: b}
	for {
		field, wire, ok := p.next()
		if !ok {
			return
		}
		switch {
		case field == 1 && wire == wireFixed64:
			q.Set(model.LTP, paise(p.double()))
		case field == 2 && wire == wireVarint:
			q.TS = p.int64()
		case field == 3 && wire == wireVarint:
			q.Set(model.LTQ, p.int64())
		case field == 4 && wire == wireFixed64:
			q.Set(model.PrevClose, paise(p.double()))
		default:
			p.skip(wire)
		}
	}
}

// fullFeed is a oneof: marketFF (1) for tradables, indexFF (2) for indices.
func fullFeed(b []byte, q *model.Quote, book *model.Book, fno bool) {
	p := pb{b: b}
	for {
		field, wire, ok := p.next()
		if !ok {
			return
		}
		if wire != wireBytes || field > 2 {
			p.skip(wire)
			continue
		}
		body := p.bytes()
		if field == 1 {
			marketFull(body, q, book, fno)
		} else {
			indexFull(body, q)
		}
	}
}

func marketFull(b []byte, q *model.Quote, book *model.Book, fno bool) {
	p := pb{b: b}
	for {
		field, wire, ok := p.next()
		if !ok {
			return
		}
		switch {
		case field == 1 && wire == wireBytes:
			ltpc(p.bytes(), q)
		case field == 2 && wire == wireBytes:
			depth(p.bytes(), q, book)
		case field == 4 && wire == wireBytes:
			dayOHLC(p.bytes(), q)
		case field == 5 && wire == wireFixed64:
			q.Set(model.ATP, paise(p.double()))
		case field == 6 && wire == wireVarint:
			q.Set(model.Volume, p.int64())
		case field == 7 && wire == wireFixed64:
			if oi := p.double(); fno {
				q.Set(model.OI, int64(oi))
			}
		case field == 9 && wire == wireFixed64:
			q.Set(model.TotalBuyQty, int64(p.double()))
		case field == 10 && wire == wireFixed64:
			q.Set(model.TotalSellQty, int64(p.double()))
		default:
			p.skip(wire)
		}
	}
}

func indexFull(b []byte, q *model.Quote) {
	p := pb{b: b}
	for {
		field, wire, ok := p.next()
		if !ok {
			return
		}
		switch {
		case field == 1 && wire == wireBytes:
			ltpc(p.bytes(), q)
		case field == 2 && wire == wireBytes:
			dayOHLC(p.bytes(), q)
		default:
			p.skip(wire)
		}
	}
}

func firstLevel(b []byte, q *model.Quote, fno bool) {
	p := pb{b: b}
	for {
		field, wire, ok := p.next()
		if !ok {
			return
		}
		switch {
		case field == 1 && wire == wireBytes:
			ltpc(p.bytes(), q)
		case field == 4 && wire == wireVarint:
			q.Set(model.Volume, p.int64())
		case field == 5 && wire == wireFixed64:
			if oi := p.double(); fno {
				q.Set(model.OI, int64(oi))
			}
		default:
			p.skip(wire)
		}
	}
}

// depth reads MarketLevel: up to 5 Quote levels, each holding one bid and one ask.
func depth(b []byte, q *model.Quote, book *model.Book) {
	*book = model.Book{}
	p := pb{b: b}
	i := 0
	for {
		field, wire, ok := p.next()
		if !ok {
			break
		}
		if field != 1 || wire != wireBytes || i >= len(book.Bids) {
			p.skip(wire)
			continue
		}
		lv := pb{b: p.bytes()}
		for {
			f, w, ok := lv.next()
			if !ok {
				break
			}
			switch {
			case f == 1 && w == wireVarint:
				book.Bids[i].Qty = lv.int64()
			case f == 2 && w == wireFixed64:
				book.Bids[i].Price = paise(lv.double())
			case f == 3 && w == wireVarint:
				book.Asks[i].Qty = lv.int64()
			case f == 4 && w == wireFixed64:
				book.Asks[i].Price = paise(lv.double())
			default:
				lv.skip(w)
			}
		}
		i++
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

// dayOHLC takes open, high and low from the "1d" entry of MarketOHLC.
func dayOHLC(b []byte, q *model.Quote) {
	p := pb{b: b}
	for {
		field, wire, ok := p.next()
		if !ok {
			return
		}
		if field != 1 || wire != wireBytes {
			p.skip(wire)
			continue
		}
		c := pb{b: p.bytes()}
		var interval string
		var open, high, low float64
		for {
			f, w, ok := c.next()
			if !ok {
				break
			}
			switch {
			case f == 1 && w == wireBytes:
				interval = string(c.bytes())
			case f == 2 && w == wireFixed64:
				open = c.double()
			case f == 3 && w == wireFixed64:
				high = c.double()
			case f == 4 && w == wireFixed64:
				low = c.double()
			default:
				c.skip(w)
			}
		}
		if strings.EqualFold(interval, "1d") {
			q.Set(model.Open, paise(open))
			q.Set(model.High, paise(high))
			q.Set(model.Low, paise(low))
		}
	}
}

func paise(rupees float64) int64 { return int64(math.Round(rupees * 100)) }
