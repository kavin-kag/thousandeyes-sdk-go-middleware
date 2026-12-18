package client_test

import (
	"testing"

	"github.com/thousandeyes/thousandeyes-sdk-go/v5/client"
)

func TestConfigurationUnkeyedLiteral(t *testing.T) {
	cfg := client.Configuration{
		"",
		false,
		"https://api.thousandeyes.com/v7",
		"",
		nil,
		nil,
		nil,
	}
	if cfg.ServerURL != "https://api.thousandeyes.com/v7" {
		t.Fatalf("ServerURL = %q", cfg.ServerURL)
	}
}

func TestConfigurationCopyDoesNotPanic(t *testing.T) {
	cfg := client.NewConfiguration().WithMiddleware(client.MiddlewareFuncs{})
	copied := *cfg
	if copied.ServerURL != cfg.ServerURL {
		t.Fatalf("copied ServerURL = %q, want %q", copied.ServerURL, cfg.ServerURL)
	}
}
