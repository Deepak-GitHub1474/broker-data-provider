package config

import "testing"

func TestBrokerDefaultsToAngelOne(t *testing.T) {
	t.Setenv("BROKER", "")
	t.Setenv("ANGEL_CLIENT_ID", "c")
	t.Setenv("ANGEL_MPIN", "m")
	t.Setenv("ANGEL_TOTP_SECRET", "t")
	t.Setenv("ANGEL_API_KEY", "k")
	c, err := Load()
	if err != nil || c.Broker != AngelOne {
		t.Fatalf("broker %q err %v", c.Broker, err)
	}
	t.Setenv("BROKER", "nope")
	if _, err := Load(); err == nil {
		t.Fatal("unknown broker accepted")
	}
}
