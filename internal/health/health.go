package health

import (
	"context"
	"log/slog"
	"time"

	"broker-data-provider/internal/broker"
	"broker-data-provider/internal/feed"
)

func Report(ctx context.Context, log *slog.Logger, b broker.Broker, f *feed.Feed) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	var last [6]int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		now := [6]int64{f.Received.Load(), f.Published.Load(), f.Unchanged.Load(), f.Unknown.Load(), f.Failed.Load(), f.Bars.Load()}
		log.Info("health",
			"broker", b.Name(),
			"sockets", b.Connected(),
			"tokens", b.Subscribed(),
			"received_per_s", (now[0]-last[0])/60,
			"published_per_s", (now[1]-last[1])/60,
			"unchanged", now[2]-last[2],
			"unknown", now[3]-last[3],
			"publish_failed", now[4]-last[4],
			"bars", now[5]-last[5],
		)
		last = now
	}
}
