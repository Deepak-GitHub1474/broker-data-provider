// Package upstox streams market data through the Upstox API. Upstox tokens come from a browser
// login each day, so the adapter waits on the login session instead of logging in itself.
package upstox

import (
	"context"
	"encoding/base64"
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
	apiBase   = "https://api.upstox.com"
	dialogURL = apiBase + "/v2/login/authorization/dialog"
	tokenURL  = apiBase + "/v2/login/authorization/token"
)

type Upstox struct {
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

	pool   *pool
	ranges ranges
}

func New(keys config.Keys, dataDir string, sess *login.Session, log *slog.Logger) *Upstox {
	u := &Upstox{
		keys:      keys,
		dataDir:   dataDir,
		log:       log.With("broker", "upstox"),
		http:      &http.Client{Timeout: 60 * time.Second},
		sess:      sess,
		histCache: map[string][]model.Candle{},
		ranges:    ranges{by: map[string]yearRange{}},
	}
	u.pool = newPool(u)
	return u
}

func (u *Upstox) Name() string { return "upstox" }

// Login waits for today's browser login; it never sends credentials to Upstox on its own.
func (u *Upstox) Login(ctx context.Context) error {
	token, err := u.sess.Wait(ctx)
	if err != nil {
		return err
	}
	u.mu.Lock()
	u.token = token
	u.mu.Unlock()
	return nil
}

func (u *Upstox) accessToken() string {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.token
}

// rejected drops a token Upstox refused, so the stream waits for a new login instead of retrying it.
func (u *Upstox) rejected() {
	u.mu.Lock()
	u.token = ""
	u.mu.Unlock()
	u.sess.Expire()
	u.log.Error("Upstox rejected the access token, waiting for a new login")
}

func (u *Upstox) authorize(req *http.Request) {
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+u.accessToken())
}

// Flow is Upstox's OAuth login: redirect to Upstox, then trade the code for an access token.
func Flow(keys config.Keys, redirectURL string) login.Flow {
	client := &http.Client{Timeout: 30 * time.Second}
	return login.Flow{
		AuthURL: func(state string) string {
			q := url.Values{"response_type": {"code"}, "client_id": {keys.APIKey}, "redirect_uri": {redirectURL}, "state": {state}}
			return dialogURL + "?" + q.Encode()
		},
		Exchange: func(ctx context.Context, cb url.Values) (string, time.Time, error) {
			if cb.Get("code") == "" {
				return "", time.Time{}, fmt.Errorf("upstox login not completed: %s", cb.Get("error"))
			}
			form := url.Values{
				"code": {cb.Get("code")}, "client_id": {keys.APIKey}, "client_secret": {keys.APISecret},
				"redirect_uri": {redirectURL}, "grant_type": {"authorization_code"},
			}
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
			req.Header.Set("Accept", "application/json")
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			var out struct {
				AccessToken string `json:"access_token"`
			}
			if err := call(client, req, &out); err != nil {
				return "", time.Time{}, err
			}
			if out.AccessToken == "" {
				return "", time.Time{}, fmt.Errorf("upstox token: no access token in reply")
			}
			// Upstox access tokens are valid until 3:30 AM the next day.
			return out.AccessToken, login.NextAt(time.Now(), 3, 30, model.IST), nil
		},
	}
}

// TokenExpiry reads the expiry of an Upstox access token (a JWT) without calling Upstox.
func TokenExpiry(token string) (time.Time, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return time.Time{}, fmt.Errorf("UPSTOX_ACCESS_TOKEN is not a JWT")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, fmt.Errorf("UPSTOX_ACCESS_TOKEN: %w", err)
	}
	var claims struct {
		Exp int64 `json:"exp"`
	}
	if err := json.Unmarshal(raw, &claims); err != nil || claims.Exp == 0 {
		return time.Time{}, fmt.Errorf("UPSTOX_ACCESS_TOKEN has no expiry")
	}
	return time.Unix(claims.Exp, 0), nil
}

type apiError struct {
	Status  int
	Code    string
	Message string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("upstox HTTP %d %s: %s", e.Status, e.Code, e.Message)
}

func (e *apiError) tokenRejected() bool {
	return e.Status == http.StatusUnauthorized
}

// call sends an Upstox REST request and decodes the success body into out.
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
			Errors []struct {
				ErrorCode string `json:"errorCode"`
				Message   string `json:"message"`
			} `json:"errors"`
		}
		json.Unmarshal(raw, &e)
		ae := &apiError{Status: resp.StatusCode}
		if len(e.Errors) > 0 {
			ae.Code, ae.Message = e.Errors[0].ErrorCode, e.Errors[0].Message
		}
		return ae
	}
	return json.Unmarshal(raw, out)
}
