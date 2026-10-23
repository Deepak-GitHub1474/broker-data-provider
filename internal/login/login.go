// Package login keeps the daily access token of brokers that only log in through the browser.
package login

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"broker-data-provider/internal/config"
)

// MinKeyLen keeps LOGIN_KEY long enough that guessing it is not practical.
const MinKeyLen = 16

// A login link is good for this long, so a stale or leaked link cannot be replayed.
const stateTTL = 10 * time.Minute

// Flow is the broker's half of the login: where to send the browser, and how to turn
// the callback into an access token with its expiry.
type Flow struct {
	AuthURL  func(state string) string
	Exchange func(ctx context.Context, callback url.Values) (token string, expires time.Time, err error)
}

type Session struct {
	broker string
	file   string
	key    string
	flow   Flow
	log    *slog.Logger

	mu      sync.Mutex
	token   string
	expires time.Time
	states  map[string]time.Time
	changed chan struct{}
	fixed   bool
}

type saved struct {
	Token   string    `json:"access_token"`
	Expires time.Time `json:"expires"`
}

func New(broker, dataDir string, cfg config.Login, flow Flow, log *slog.Logger) *Session {
	s := &Session{
		broker:  broker,
		file:    filepath.Join(dataDir, broker+"-session.json"),
		key:     cfg.Key,
		flow:    flow,
		log:     log.With("broker", broker),
		states:  map[string]time.Time{},
		changed: make(chan struct{}),
	}
	if raw, err := os.ReadFile(s.file); err == nil {
		var v saved
		if json.Unmarshal(raw, &v) == nil && time.Now().Before(v.Expires) {
			s.token, s.expires = v.Token, v.Expires
		}
	}
	return s
}

// Fixed wraps a long-lived token issued by the broker (e.g. a read-only data token), so no
// browser login is needed. If the broker rejects it, Wait reports that instead of waiting.
func Fixed(broker, token string, expires time.Time, log *slog.Logger) *Session {
	return &Session{
		broker:  broker,
		log:     log.With("broker", broker),
		token:   token,
		expires: expires,
		states:  map[string]time.Time{},
		changed: make(chan struct{}),
		fixed:   true,
	}
}

// Token is the current access token, empty when there is none.
func (s *Session) Token() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Now().After(s.expires) {
		return ""
	}
	return s.token
}

// Wait returns a valid token, waiting for the browser login when there is none.
func (s *Session) Wait(ctx context.Context) (string, error) {
	asked := false
	for {
		s.mu.Lock()
		token, ok := s.token, time.Now().Before(s.expires)
		changed := s.changed
		s.mu.Unlock()
		if ok && token != "" {
			return token, nil
		}
		if s.fixed {
			return "", errors.New("the configured access token is expired or was rejected; generate a new one")
		}
		if !asked {
			s.log.Warn("login needed: open /login?key=<LOGIN_KEY> on the login server")
			asked = true
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-changed:
		case <-time.After(time.Minute):
		}
	}
}

// Expire drops a token the broker has rejected, so the next Wait asks for a new login.
func (s *Session) Expire() {
	s.mu.Lock()
	s.token, s.expires = "", time.Time{}
	s.mu.Unlock()
	if !s.fixed {
		os.Remove(s.file)
	}
}

func (s *Session) Serve(ctx context.Context, addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /login", s.start)
	mux.HandleFunc("GET /callback", s.callback)
	mux.HandleFunc("GET /status", s.status)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(shut)
	}()
	s.log.Info("login server listening", "addr", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Session) start(w http.ResponseWriter, r *http.Request) {
	if len(s.key) < MinKeyLen || subtle.ConstantTimeCompare([]byte(r.URL.Query().Get("key")), []byte(s.key)) != 1 {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var b [16]byte
	rand.Read(b[:])
	state := hex.EncodeToString(b[:])
	s.mu.Lock()
	now := time.Now()
	for st, at := range s.states {
		if now.Sub(at) > stateTTL {
			delete(s.states, st)
		}
	}
	s.states[state] = now
	s.mu.Unlock()
	http.Redirect(w, r, s.flow.AuthURL(state), http.StatusFound)
}

func (s *Session) callback(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	s.mu.Lock()
	at, ok := s.states[q.Get("state")]
	delete(s.states, q.Get("state"))
	s.mu.Unlock()
	if !ok || time.Since(at) > stateTTL {
		http.Error(w, "login link expired, start again from /login", http.StatusBadRequest)
		return
	}
	token, expires, err := s.flow.Exchange(r.Context(), q)
	if err != nil {
		s.log.Error("login failed", "err", err)
		http.Error(w, "login failed: "+err.Error(), http.StatusBadGateway)
		return
	}
	if err := s.save(token, expires); err != nil {
		s.log.Warn("session not saved to disk, kept in memory", "err", err)
	}
	s.log.Info("login ok", "expires", expires.Format(time.DateTime))
	fmt.Fprintf(w, "Logged in to %s. You can close this tab.\n", s.broker)
}

func (s *Session) status(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	v := map[string]any{"broker": s.broker, "logged_in": s.token != "" && time.Now().Before(s.expires)}
	if v["logged_in"] == true {
		v["expires"] = s.expires
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func (s *Session) save(token string, expires time.Time) error {
	s.mu.Lock()
	s.token, s.expires = token, expires
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
	raw, _ := json.Marshal(saved{Token: token, Expires: expires})
	if err := os.MkdirAll(filepath.Dir(s.file), 0o755); err != nil {
		return err
	}
	tmp := s.file + ".part"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.file)
}

// NextAt is the next time of day (IST) after now, used for a token's daily expiry.
func NextAt(now time.Time, hour, minute int, ist *time.Location) time.Time {
	n := now.In(ist)
	at := time.Date(n.Year(), n.Month(), n.Day(), hour, minute, 0, 0, ist)
	if !at.After(n) {
		at = at.AddDate(0, 0, 1)
	}
	return at
}
