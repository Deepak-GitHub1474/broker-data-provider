package login

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"broker-data-provider/internal/config"
)

func TestLoginFlowSavesTokenOnceAndReloads(t *testing.T) {
	dir := t.TempDir()
	exchanges := 0
	flow := Flow{
		AuthURL: func(state string) string { return "https://broker.example/login?state=" + state },
		Exchange: func(_ context.Context, q url.Values) (string, time.Time, error) {
			exchanges++
			return "tok-" + q.Get("code"), time.Now().Add(time.Hour), nil
		},
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := New("test", dir, config.Login{Key: "secret-secret-123"}, flow, log)

	rec := httptest.NewRecorder()
	New("test", dir, config.Login{}, flow, log).start(rec, httptest.NewRequest(http.MethodGet, "/login?key=", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unset key allowed: %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	s.start(rec, httptest.NewRequest(http.MethodGet, "/login?key=wrong", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("wrong key: %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	s.start(rec, httptest.NewRequest(http.MethodGet, "/login?key=secret-secret-123", nil))
	loc, _ := url.Parse(rec.Header().Get("Location"))
	state := loc.Query().Get("state")
	if rec.Code != http.StatusFound || state == "" {
		t.Fatalf("redirect %d %q", rec.Code, loc)
	}

	cb := "/callback?code=abc&state=" + state
	rec = httptest.NewRecorder()
	s.callback(rec, httptest.NewRequest(http.MethodGet, cb, nil))
	if rec.Code != http.StatusOK || s.Token() != "tok-abc" {
		t.Fatalf("callback %d token %q", rec.Code, s.Token())
	}

	rec = httptest.NewRecorder()
	s.callback(rec, httptest.NewRequest(http.MethodGet, cb, nil))
	if rec.Code != http.StatusBadRequest || exchanges != 1 {
		t.Fatalf("replayed link: %d, exchanges %d", rec.Code, exchanges)
	}

	again := New("test", dir, config.Login{Key: "secret-secret-123"}, flow, log)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if tok, err := again.Wait(ctx); err != nil || tok != "tok-abc" {
		t.Fatalf("reload %q %v", tok, err)
	}

	again.Expire()
	if again.Token() != "" || New("test", dir, config.Login{}, flow, log).Token() != "" {
		t.Fatal("expired token still kept")
	}
}

func TestNextAtRollsToTomorrow(t *testing.T) {
	ist := time.FixedZone("IST", 5*3600+1800)
	now := time.Date(2026, 10, 23, 9, 0, 0, 0, ist)
	if got := NextAt(now, 6, 0, ist); !strings.HasPrefix(got.Format(time.DateTime), "2026-10-24 06:00") {
		t.Fatalf("got %s", got)
	}
	if got := NextAt(now, 15, 30, ist); !strings.HasPrefix(got.Format(time.DateTime), "2026-10-23 15:30") {
		t.Fatalf("got %s", got)
	}
}

func TestFixedTokenNeedsNoLoginAndFailsWhenRejected(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := Fixed("test", "long-lived", time.Now().Add(time.Hour), log)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if tok, err := s.Wait(ctx); err != nil || tok != "long-lived" {
		t.Fatalf("got %q %v", tok, err)
	}
	s.Expire()
	if _, err := s.Wait(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("rejected fixed token should fail at once, got %v", err)
	}
}
