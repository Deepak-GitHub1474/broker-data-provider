package config

import (
	"fmt"
	"os"
	"strings"
)

const (
	AngelOne = "angelone"
	Upstox   = "upstox"
)

// minLoginKey matches login.MinKeyLen; a short key would make /login guessable.
const minLoginKey = 16

type Config struct {
	NatsURL  string
	DataDir  string
	LogLevel string
	Broker   string
	Angel    Angel
	Upstox   Keys
	// UpstoxToken is Upstox's long-lived read-only data token; when set, no daily login is needed.
	UpstoxToken string
	Login       Login
	Universe    Universe
}

type Angel struct {
	ClientID   string
	MPIN       string
	TOTPSecret string
	APIKey     string
}

// Keys are an app's credentials for brokers that log in through the browser each day.
type Keys struct {
	APIKey    string
	APISecret string
}

// Login serves the daily browser login for brokers that need one.
type Login struct {
	Addr        string
	Key         string
	RedirectURL string
}

type Universe struct {
	Indices           []string
	OptionUnderlyings []string
	Expiries          int
	StrikesEachSide   int
	RecentreAfter     int
}

func Load() (Config, error) {
	c := Config{
		NatsURL:  env("NATS_URL", "nats://127.0.0.1:4222"),
		DataDir:  env("DATA_DIR", "data"),
		LogLevel: env("LOG_LEVEL", "info"),
		Broker:   strings.ToLower(env("BROKER", AngelOne)),
		Angel: Angel{
			ClientID:   os.Getenv("ANGEL_CLIENT_ID"),
			MPIN:       os.Getenv("ANGEL_MPIN"),
			TOTPSecret: os.Getenv("ANGEL_TOTP_SECRET"),
			APIKey:     os.Getenv("ANGEL_API_KEY"),
		},
		Upstox: Keys{
			APIKey:    os.Getenv("UPSTOX_API_KEY"),
			APISecret: os.Getenv("UPSTOX_API_SECRET"),
		},
		UpstoxToken: os.Getenv("UPSTOX_ACCESS_TOKEN"),
		Login: Login{
			Addr:        env("LOGIN_ADDR", ":8090"),
			Key:         os.Getenv("LOGIN_KEY"),
			RedirectURL: os.Getenv("LOGIN_REDIRECT_URL"),
		},
		Universe: Universe{
			Indices:           list("INDICES", "NIFTY,BANKNIFTY,FINNIFTY,MIDCPNIFTY,NIFTYNXT50,INDIAVIX,SENSEX,SENSEX50,BANKEX"),
			OptionUnderlyings: list("OPTION_UNDERLYINGS", "NIFTY,BANKNIFTY,FINNIFTY,MIDCPNIFTY,SENSEX"),
			Expiries:          2,
			StrikesEachSide:   20,
			RecentreAfter:     3,
		},
	}
	var required map[string]string
	switch c.Broker {
	case AngelOne:
		required = map[string]string{
			"ANGEL_CLIENT_ID": c.Angel.ClientID, "ANGEL_MPIN": c.Angel.MPIN,
			"ANGEL_TOTP_SECRET": c.Angel.TOTPSecret, "ANGEL_API_KEY": c.Angel.APIKey,
		}
	case Upstox:
		if c.UpstoxToken != "" {
			break
		}
		required = map[string]string{
			"UPSTOX_API_KEY": c.Upstox.APIKey, "UPSTOX_API_SECRET": c.Upstox.APISecret,
			"LOGIN_KEY": c.Login.Key, "LOGIN_REDIRECT_URL": c.Login.RedirectURL,
		}
		if c.Login.Key != "" && len(c.Login.Key) < minLoginKey {
			return c, fmt.Errorf("LOGIN_KEY must be at least %d characters", minLoginKey)
		}
	default:
		return c, fmt.Errorf("unknown BROKER %q", c.Broker)
	}
	var missing []string
	for name, v := range required {
		if v == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return c, fmt.Errorf("missing env: %s", strings.Join(missing, ", "))
	}
	return c, nil
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func list(key, def string) []string {
	return strings.Split(env(key, def), ",")
}
