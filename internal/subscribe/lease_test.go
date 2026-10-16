package subscribe

import (
	"io"
	"log/slog"
	"testing"

	"broker-data-provider/internal/config"
	"broker-data-provider/internal/instruments"
	"broker-data-provider/internal/model"
)

type rec struct{ sub, unsub []string }

func (r *rec) Subscribe(refs []string)   { r.sub = append(r.sub, refs...) }
func (r *rec) Unsubscribe(refs []string) { r.unsub = append(r.unsub, refs...) }

func TestLeaseSubscribesOnceAndReportsUnknown(t *testing.T) {
	in := model.Instrument{Exchange: "NSE", Kind: model.Equity, Underlying: "RELIANCE"}
	in.Token = model.TokenOf("NSE", model.Equity, "RELIANCE", "", 0, "")
	tb, _ := instruments.Build([]model.Listing{{Instrument: in, Ref: "1|2885"}})
	r := &rec{}
	m := New(tb, r, config.Universe{}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	unknown := m.Lease([]string{"NSE:EQ:RELIANCE", "NSE:EQ:NOPE"})
	m.Lease([]string{"NSE:EQ:RELIANCE"}) // renewal must not resubscribe
	if len(unknown) != 1 || unknown[0] != "NSE:EQ:NOPE" {
		t.Fatalf("unknown %v", unknown)
	}
	if len(r.sub) != 1 || r.sub[0] != "1|2885" {
		t.Fatalf("subscribed %v", r.sub)
	}
}
