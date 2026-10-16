package bus

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"broker-data-provider/internal/model"
)

const (
	barsCacheFor = 15 * time.Second
	barsBatch    = 1000
)

// Bar is [ts, open, high, low, close, volume, oi].
type Bar [7]float64

type Bars struct {
	js    jetstream.JetStream
	mu    sync.Mutex
	cache map[string]cachedBars
}

type cachedBars struct {
	at   time.Time
	data map[string][]Bar
}

func NewBars(js jetstream.JetStream) *Bars {
	return &Bars{js: js, cache: map[string]cachedBars{}}
}

// Today returns today's session bars (09:15-15:30 IST) on subject (e.g. NFO.NIFTY) for
// tokens starting with prefix, merged into interval-minute buckets; minutes > 0 keeps
// only that many recent minutes.
func (b *Bars) Today(ctx context.Context, subject, prefix string, interval, minutes int) (map[string][]Bar, error) {
	key := subject + "|" + prefix + "|" + strconv.Itoa(interval) + "|" + strconv.Itoa(minutes)
	b.mu.Lock()
	if c, ok := b.cache[key]; ok && time.Since(c.at) < barsCacheFor {
		b.mu.Unlock()
		return c.data, nil
	}
	b.mu.Unlock()

	now := time.Now().In(model.IST)
	start := time.Date(now.Year(), now.Month(), now.Day(), 9, 15, 0, 0, model.IST)
	close := start.Add(6*time.Hour + 15*time.Minute)
	end := close.UnixMilli()
	if minutes > 0 {
		last := now
		if now.After(close) {
			last = close
		}
		if recent := last.Add(-time.Duration(minutes) * time.Minute); recent.After(start) {
			start = recent
		}
	}
	cons, err := b.js.OrderedConsumer(ctx, BarStream, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{"bar." + subject},
		DeliverPolicy:  jetstream.DeliverByStartTimePolicy,
		OptStartTime:   &start,
	})
	if err != nil {
		return nil, err
	}
	info, err := cons.Info(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string][]Bar{}
	step := int64(interval) * 60_000
	for pending := info.NumPending; pending > 0; {
		batch, err := cons.Fetch(barsBatch, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			return nil, err
		}
		got := 0
		for msg := range batch.Messages() {
			got++
			if meta, err := msg.Metadata(); err == nil {
				pending = meta.NumPending
			}
			var in struct {
				Token  string  `json:"token"`
				TS     int64   `json:"ts"`
				Open   float64 `json:"open"`
				High   float64 `json:"high"`
				Low    float64 `json:"low"`
				Close  float64 `json:"close"`
				Volume float64 `json:"volume"`
				OI     float64 `json:"oi"`
			}
			if json.Unmarshal(msg.Data(), &in) != nil || in.TS >= end || !strings.HasPrefix(in.Token, prefix) {
				continue
			}
			bucket := float64(in.TS - in.TS%step)
			series := out[in.Token]
			if n := len(series); n > 0 && series[n-1][0] == bucket {
				last := &series[n-1]
				last[2], last[3], last[4] = max(last[2], in.High), min(last[3], in.Low), in.Close
				last[5] += in.Volume
				if in.OI != 0 {
					last[6] = in.OI
				}
			} else {
				out[in.Token] = append(series, Bar{bucket, in.Open, in.High, in.Low, in.Close, in.Volume, in.OI})
			}
		}
		if got == 0 || batch.Error() != nil {
			break
		}
	}

	b.mu.Lock()
	for k, c := range b.cache {
		if time.Since(c.at) >= barsCacheFor {
			delete(b.cache, k)
		}
	}
	b.cache[key] = cachedBars{at: time.Now(), data: out}
	b.mu.Unlock()
	return out, nil
}
