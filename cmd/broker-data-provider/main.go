package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/broker/angel"
	"broker-data-provider/internal/broker/upstox"
	"broker-data-provider/internal/bus"
	"broker-data-provider/internal/canonical"
	"broker-data-provider/internal/config"
	"broker-data-provider/internal/feed"
	"broker-data-provider/internal/health"
	"broker-data-provider/internal/instruments"
	"broker-data-provider/internal/login"
	"broker-data-provider/internal/model"
	"broker-data-provider/internal/reference"
	"broker-data-provider/internal/subscribe"
)

// Each day starts fresh at this IST hour so no state carries over.
const dayStartHour = 8

// Repeated failed logins can lock the broker account, so retries slow down.
const maxRetry = 30 * time.Minute

func main() {
	cfg, err := config.Load()
	log := newLogger(cfg.LogLevel)
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, log); err != nil && ctx.Err() == nil {
		log.Error("stopped", "err", err)
		os.Exit(1)
	}
	log.Info("shut down")
}

func run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	nc, err := bus.Connect(cfg.NatsURL, log)
	if err != nil {
		return err
	}
	defer nc.Drain()
	js, kv, err := bus.Setup(ctx, nc)
	if err != nil {
		return err
	}
	go reference.KeepFiiDii(ctx, kv, log)
	bars := bus.NewBars(js)

	newBroker, err := brokerFor(ctx, cfg, log)
	if err != nil {
		return err
	}

	retry := time.Minute
	for ctx.Err() == nil {
		dayCtx, cancel := context.WithDeadline(ctx, nextDayStart(time.Now()))
		err := runDay(dayCtx, cfg, log, nc, kv, bars, newBroker())
		dayOver := dayCtx.Err() != nil
		cancel()
		switch {
		case ctx.Err() != nil:
			return nil
		case !dayOver && err != nil:
			log.Error("session failed, retrying", "err", err, "in", retry.String())
			select {
			case <-ctx.Done():
			case <-time.After(retry):
			}
			retry = min(retry*2, maxRetry)
		default:
			retry = time.Minute
			log.Info("new trading day, starting a fresh session")
		}
	}
	return nil
}

// brokerFor picks the broker from BROKER; each trading day gets a fresh instance.
func brokerFor(ctx context.Context, cfg config.Config, log *slog.Logger) (func() broker.Broker, error) {
	switch cfg.Broker {
	case config.AngelOne:
		return func() broker.Broker { return angel.New(cfg.Angel, cfg.DataDir, log) }, nil
	case config.Upstox:
		var sess *login.Session
		if cfg.UpstoxToken != "" {
			expires, err := upstox.TokenExpiry(cfg.UpstoxToken)
			if err != nil {
				return nil, err
			}
			sess = login.Fixed(cfg.Broker, cfg.UpstoxToken, expires, log)
			log.Info("using UPSTOX_ACCESS_TOKEN, no daily login", "expires", expires.In(model.IST).Format(time.DateOnly))
		} else {
			sess = login.New(cfg.Broker, cfg.DataDir, cfg.Login, upstox.Flow(cfg.Upstox, cfg.Login.RedirectURL), log)
			go serveLogin(ctx, sess, cfg.Login.Addr, log)
		}
		return func() broker.Broker { return upstox.New(cfg.Upstox, cfg.DataDir, sess, log) }, nil
	}
	return nil, fmt.Errorf("unknown broker %q", cfg.Broker)
}

func serveLogin(ctx context.Context, sess *login.Session, addr string, log *slog.Logger) {
	if err := sess.Serve(ctx, addr); err != nil {
		log.Error("login server stopped", "err", err)
	}
}

func runDay(ctx context.Context, cfg config.Config, log *slog.Logger, nc *nats.Conn, kv jetstream.KeyValue, bars *bus.Bars, b broker.Broker) error {
	if err := b.Login(ctx); err != nil {
		return err
	}
	start := time.Now()
	raws, err := b.Instruments(ctx)
	if err != nil {
		return err
	}
	listings, warnings := canonical.Build(raws)
	for _, w := range warnings {
		log.Warn("instrument check", "issue", w.Issue, "count", w.Count, "examples", w.Examples)
	}
	table, err := instruments.Build(listings)
	if err != nil {
		return err
	}
	raws, listings = nil, nil
	log.Info("instruments ready", "count", len(table.List), "option_chains", len(table.Chains),
		"took", time.Since(start).Round(time.Millisecond).String())

	today := model.Today()
	prev := map[int32]int64{}
	byToken, file := reference.LoadPrevOI(cfg.DataDir, today)
	for tok, oi := range byToken {
		if i, ok := table.ByToken(tok); ok {
			prev[i] = oi
		}
	}
	log.Info("previous OI loaded", "file", file, "tokens", len(prev))

	subs := subscribe.New(table, b, cfg.Universe, log)
	f := feed.New(table, nc, subs.Spots(), subs.OnSpot, prev)
	depth := func(tokens []string) []string {
		unknown := subs.Lease(tokens)
		idxs := make([]int32, 0, len(tokens))
		for _, tok := range tokens {
			if i, ok := table.ByToken(tok); ok {
				idxs = append(idxs, i)
			}
		}
		f.WatchDepth(idxs, time.Now().Add(subscribe.LeaseTTL).UnixMilli())
		return unknown
	}
	stop, err := bus.Serve(nc, bus.Handlers{Table: table, Live: f, Snapshot: f.Snapshot, Lease: subs.Lease, Depth: depth, History: b.History, Bars: bars})
	if err != nil {
		return err
	}
	defer stop()
	defer saveOI(cfg.DataDir, today, f, log)

	go health.Report(ctx, log, b, f)
	go subs.Sweep(ctx)
	go flushBars(ctx, f)
	go saveOIAfterClose(ctx, cfg.DataDir, today, f, log)
	subs.Start()
	go reference.KeepAverageVolume(ctx, kv, stockRefs(table), b.History, log)
	streamCtx, stopStream := context.WithDeadline(ctx, streamEnd(time.Now()))
	defer stopStream()
	b.Run(streamCtx, f.OnQuote)
	if ctx.Err() == nil {
		log.Info("market closed, broker stream stopped until the next trading day", "next", nextDayStart(time.Now()).Format(time.DateTime))
	}
	<-ctx.Done()
	return ctx.Err()
}

// Bars close 3 s after the minute so late exchange timestamps still fit.
func flushBars(ctx context.Context, f *feed.Feed) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			f.FlushBars(now.Add(-3 * time.Second).UnixMilli())
		}
	}
}

func saveOIAfterClose(ctx context.Context, dir, today string, f *feed.Feed, log *slog.Logger) {
	now := time.Now().In(model.IST)
	at := time.Date(now.Year(), now.Month(), now.Day(), 15, 35, 0, 0, model.IST)
	if now.After(at) {
		return
	}
	select {
	case <-ctx.Done():
	case <-time.After(at.Sub(now)):
		saveOI(dir, today, f, log)
	}
}

// Only after 15:30 IST, since it becomes tomorrow's prev_oi.
func saveOI(dir, today string, f *feed.Feed, log *slog.Logger) {
	now := time.Now().In(model.IST)
	if now.Format(time.DateOnly) != today || now.Hour()*60+now.Minute() < 15*60+30 {
		return
	}
	oi := f.OpenInterest()
	if err := reference.SaveOI(dir, today, oi); err != nil {
		log.Warn("closing OI not saved", "err", err)
		return
	}
	log.Info("closing OI saved", "tokens", len(oi))
}

func stockRefs(table *instruments.Table) map[string]string {
	refs := map[string]string{}
	for _, c := range table.ChainRefs() {
		if i, ok := table.ByToken(c.Spot); ok && table.List[i].Kind == model.Equity {
			refs[c.Spot] = table.Ref[i]
		}
	}
	return refs
}

// Closed days keep the last session, so the next fresh start is the next trading day.
func nextDayStart(now time.Time) time.Time {
	n := now.In(model.IST)
	at := time.Date(n.Year(), n.Month(), n.Day(), dayStartHour, 0, 0, 0, model.IST)
	if !n.Before(at) {
		at = at.AddDate(0, 0, 1)
	}
	for i := 0; i < 14 && !model.TradingDay(at); i++ {
		at = at.AddDate(0, 0, 1)
	}
	return at
}

// The broker stream stops at the first midnight that begins a closed day; a manual start streams through its own day.
func streamEnd(now time.Time) time.Time {
	n := now.In(model.IST)
	at := time.Date(n.Year(), n.Month(), n.Day(), 0, 0, 0, 0, model.IST).AddDate(0, 0, 1)
	for i := 0; i < 14 && model.TradingDay(at); i++ {
		at = at.AddDate(0, 0, 1)
	}
	return at
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	l.UnmarshalText([]byte(level))
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: l,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				a.Value = slog.TimeValue(a.Value.Time().In(model.IST))
			}
			return a
		},
	}))
}
