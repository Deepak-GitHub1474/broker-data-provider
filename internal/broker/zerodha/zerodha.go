// Package zerodha streams market data through Kite Connect. Kite tokens come from a browser
// login each day, so the adapter waits on the login session instead of logging in itself.
package zerodha

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"broker-data-provider/internal/config"
	"broker-data-provider/internal/login"
	"broker-data-provider/internal/model"
)

const (
	apiBase    = "https://api.kite.trade"
	loginBase  = "https://kite.zerodha.com/connect/login"
	apiVersion = "3"
)

type Zerodha struct {
	keys    config.Keys
	dataDir string
	log     *slog.Logger
	http    *http.Client
	sess    *login.Session

	mu    sync.RWMutex
	token string

	histMu    sync.Mutex
	histLast  time.Time
	histCache map[string][]model.Candle

	pool *pool
}

func New(keys config.Keys, dataDir string, sess *login.Session, log *slog.Logger) *Zerodha {
	z := &Zerodha{
		keys:      keys,
		dataDir:   dataDir,
		log:       log.With("broker", "zerodha"),
		http:      &http.Client{Timeout: 60 * time.Second},
		sess:      sess,
		histCache: map[string][]model.Candle{},
	}
	z.pool = newPool(z)
	return z
}

func (z *Zerodha) Name() string { return "zerodha" }

// Login waits for today's browser login; it never sends credentials to Kite on its own.
func (z *Zerodha) Login(ctx context.Context) error {
	token, err := z.sess.Wait(ctx)
	if err != nil {
		return err
	}
	z.mu.Lock()
	z.token = token
	z.mu.Unlock()
	return nil
}

func (z *Zerodha) accessToken() string {
	z.mu.RLock()
	defer z.mu.RUnlock()
	return z.token
}

// rejected drops a token Kite refused, so the stream waits for a new login instead of retrying it.
func (z *Zerodha) rejected() {
	z.mu.Lock()
	z.token = ""
	z.mu.Unlock()
	z.sess.Expire()
	z.log.Error("Kite rejected the access token, waiting for a new login")
}

func (z *Zerodha) authorize(req *http.Request) {
	req.Header.Set("X-Kite-Version", apiVersion)
	req.Header.Set("Authorization", "token "+z.keys.APIKey+":"+z.accessToken())
}

// Flow is Kite's browser login: redirect to Kite, then trade the request token for an access token.
func Flow(keys config.Keys) login.Flow {
	client := &http.Client{Timeout: 30 * time.Second}
	return login.Flow{
		AuthURL: func(state string) string {
			q := url.Values{"v": {apiVersion}, "api_key": {keys.APIKey}, "redirect_params": {"state=" + state}}
			return loginBase + "?" + q.Encode()
		},
		Exchange: func(ctx context.Context, cb url.Values) (string, time.Time, error) {
			if st := cb.Get("status"); cb.Get("request_token") == "" || st != "" && st != "success" {
				return "", time.Time{}, fmt.Errorf("kite login not completed: %s", st)
			}
			sum := sha256.Sum256([]byte(keys.APIKey + cb.Get("request_token") + keys.APISecret))
			form := url.Values{"api_key": {keys.APIKey}, "request_token": {cb.Get("request_token")}, "checksum": {hex.EncodeToString(sum[:])}}
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, apiBase+"/session/token", strings.NewReader(form.Encode()))
			req.Header.Set("X-Kite-Version", apiVersion)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			var out struct {
				Data struct {
					AccessToken string `json:"access_token"`
				} `json:"data"`
			}
			if err := call(client, req, &out); err != nil {
				return "", time.Time{}, err
			}
			if out.Data.AccessToken == "" {
				return "", time.Time{}, fmt.Errorf("kite session: no access token in reply")
			}
			// Kite access tokens are valid until 6 AM the next day.
			return out.Data.AccessToken, login.NextAt(time.Now(), 6, 0, model.IST), nil
		},
	}
}

// apiError is Kite's error envelope; TokenException means the access token is no longer valid.
type apiError struct {
	Status    int
	ErrorType string
	Message   string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("kite HTTP %d %s: %s", e.Status, e.ErrorType, e.Message)
}

func (e *apiError) tokenRejected() bool {
	return e.ErrorType == "TokenException" || e.Status == http.StatusForbidden
}

// call sends a Kite REST request and decodes the success body into out.
func call(client *http.Client, req *http.Request, out any) error {
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			ErrorType string `json:"error_type"`
			Message   string `json:"message"`
		}
		json.Unmarshal(raw, &e)
		return &apiError{Status: resp.StatusCode, ErrorType: e.ErrorType, Message: e.Message}
	}
	return json.Unmarshal(raw, out)
}
