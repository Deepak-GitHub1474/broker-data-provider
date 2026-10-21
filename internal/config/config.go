package config

import (
	"fmt"
	"os"
	"strings"
)

type Config struct {
	NatsURL  string
	DataDir  string
	LogLevel string
	Angel    Angel
	Universe Universe
}

type Angel struct {
	ClientID   string
	MPIN       string
	TOTPSecret string
	APIKey     string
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
		Angel: Angel{
			ClientID:   os.Getenv("ANGEL_CLIENT_ID"),
			MPIN:       os.Getenv("ANGEL_MPIN"),
			TOTPSecret: os.Getenv("ANGEL_TOTP_SECRET"),
			APIKey:     os.Getenv("ANGEL_API_KEY"),
		},
		Universe: Universe{
			Indices:           list("INDICES", "NIFTY,BANKNIFTY,FINNIFTY,MIDCPNIFTY,NIFTYNXT50,INDIAVIX,SENSEX,SENSEX50,BANKEX"),
			OptionUnderlyings: list("OPTION_UNDERLYINGS", "NIFTY,BANKNIFTY,FINNIFTY,MIDCPNIFTY,SENSEX"),
			Expiries:          2,
			StrikesEachSide:   20,
			RecentreAfter:     3,
		},
	}
	var missing []string
	for name, v := range map[string]string{
		"ANGEL_CLIENT_ID": c.Angel.ClientID, "ANGEL_MPIN": c.Angel.MPIN,
		"ANGEL_TOTP_SECRET": c.Angel.TOTPSecret, "ANGEL_API_KEY": c.Angel.APIKey,
	} {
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
