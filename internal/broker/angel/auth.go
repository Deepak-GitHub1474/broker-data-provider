package angel

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base32"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"broker-data-provider/internal/config"
	"broker-data-provider/internal/model"
)

const (
	apiBase  = "https://apiconnect.angelone.in"
	loginURL = apiBase + "/rest/auth/angelbroking/user/v1/loginByPassword"
)

type session struct {
	jwt  string
	feed string
}

type Angel struct {
	cfg     config.Angel
	dataDir string
	log     *slog.Logger
	http    *http.Client

	mu        sync.RWMutex
	sess      session
	lastLogin time.Time

	histMu    sync.Mutex
	histLast  time.Time
	histCache map[string][]model.Candle

	pool *pool
}

func New(cfg config.Angel, dataDir string, log *slog.Logger) *Angel {
	a := &Angel{
		cfg:       cfg,
		dataDir:   dataDir,
		log:       log.With("broker", "angelone"),
		http:      &http.Client{Timeout: 60 * time.Second},
		histCache: map[string][]model.Candle{},
	}
	a.pool = newPool(a)
	return a
}

func (a *Angel) Name() string { return "angelone" }

func (a *Angel) Login(ctx context.Context) error {
	code, err := totp(a.cfg.TOTPSecret, time.Now())
	if err != nil {
		return fmt.Errorf("angel login: bad TOTP secret: %w", err)
	}
	body, _ := json.Marshal(map[string]string{
		"clientcode": a.cfg.ClientID, "password": a.cfg.MPIN, "totp": code,
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, loginURL, bytes.NewReader(body))
	a.headers(req, "")
	resp, err := a.http.Do(req)
	if err != nil {
		return fmt.Errorf("angel login: %w", err)
	}
	defer resp.Body.Close()
	var out struct {
		Status    bool   `json:"status"`
		Message   string `json:"message"`
		ErrorCode string `json:"errorcode"`
		Data      struct {
			JWT  string `json:"jwtToken"`
			Feed string `json:"feedToken"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return fmt.Errorf("angel login: unreadable reply (HTTP %d): %w", resp.StatusCode, err)
	}
	if !out.Status || out.Data.JWT == "" {
		return fmt.Errorf("angel login failed: %s %s", out.ErrorCode, out.Message)
	}
	a.mu.Lock()
	a.sess = session{jwt: strings.TrimPrefix(out.Data.JWT, "Bearer "), feed: out.Data.Feed}
	a.lastLogin = time.Now()
	a.mu.Unlock()
	a.log.Info("login ok", "client", a.cfg.ClientID)
	return nil
}

// relogin logs in again at most once per 5 minutes, so rejected sockets cannot flood Angel with logins.
func (a *Angel) relogin(ctx context.Context) error {
	a.mu.RLock()
	recent := time.Since(a.lastLogin) < 5*time.Minute
	a.mu.RUnlock()
	if recent {
		return nil
	}
	return a.Login(ctx)
}

func (a *Angel) session() session {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.sess
}

func (a *Angel) headers(req *http.Request, jwt string) {
	h := req.Header
	h.Set("Content-Type", "application/json")
	h.Set("Accept", "application/json")
	h.Set("X-UserType", "USER")
	h.Set("X-SourceID", "WEB")
	h.Set("X-ClientLocalIP", "127.0.0.1")
	h.Set("X-ClientPublicIP", "127.0.0.1")
	h.Set("X-MACAddress", "00:00:00:00:00:00")
	h.Set("X-PrivateKey", a.cfg.APIKey)
	if jwt != "" {
		h.Set("Authorization", "Bearer "+jwt)
	}
}

func totp(secret string, now time.Time) (string, error) {
	s := strings.ToUpper(strings.ReplaceAll(secret, " ", ""))
	key, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(strings.TrimRight(s, "="))
	if err != nil {
		return "", err
	}
	var msg [8]byte
	binary.BigEndian.PutUint64(msg[:], uint64(now.Unix()/30))
	mac := hmac.New(sha1.New, key)
	mac.Write(msg[:])
	sum := mac.Sum(nil)
	off := sum[len(sum)-1] & 0x0f
	n := binary.BigEndian.Uint32(sum[off:off+4]) & 0x7fffffff
	return fmt.Sprintf("%06d", n%1_000_000), nil
}
