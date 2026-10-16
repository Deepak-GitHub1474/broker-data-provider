package reference

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"broker-data-provider/internal/model"
)

const (
	avgVolumeKey   = "avg_volume"
	avgVolumeDays  = 5
	avgVolumeRange = 14 * 24 * time.Hour
)

type History func(ctx context.Context, ref, interval string, from, to time.Time) ([]model.Candle, error)

type averageVolume struct {
	Date    string           `json:"date"`
	Volumes map[string]int64 `json:"volumes"`
}

// KeepAverageVolume stores each stock's average daily volume over the last five
// sessions in meta key "avg_volume", once a day; history calls are paced by the broker.
func KeepAverageVolume(ctx context.Context, kv jetstream.KeyValue, refs map[string]string, history History, log *slog.Logger) {
	today := model.Today()
	if e, err := kv.Get(ctx, avgVolumeKey); err == nil {
		var saved averageVolume
		if json.Unmarshal(e.Value(), &saved) == nil && saved.Date == today {
			return
		}
	}
	start := time.Now()
	dayStart, _ := time.ParseInLocation(time.DateOnly, today, model.IST)
	out := averageVolume{Date: today, Volumes: make(map[string]int64, len(refs))}
	failed := 0
	for token, ref := range refs {
		if ctx.Err() != nil {
			return
		}
		candles, err := history(ctx, ref, "1d", dayStart.Add(-avgVolumeRange), dayStart.Add(-time.Minute))
		if err != nil || len(candles) == 0 {
			failed++
			continue
		}
		recent := candles[max(0, len(candles)-avgVolumeDays):]
		var sum int64
		for _, c := range recent {
			sum += c.Volume
		}
		out.Volumes[token] = sum / int64(len(recent))
	}
	b, _ := json.Marshal(out)
	if _, err := kv.Put(ctx, avgVolumeKey, b); err != nil {
		log.Warn("average volume not saved", "err", err)
		return
	}
	log.Info("average volume saved", "stocks", len(out.Volumes), "failed", failed, "took", time.Since(start).Round(time.Second).String())
}
