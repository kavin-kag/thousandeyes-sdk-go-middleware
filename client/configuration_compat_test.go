package client_test

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/thousandeyes/thousandeyes-sdk-go/v5/client"
	"github.com/thousandeyes/thousandeyes-sdk-go/v5/usage"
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

// A Configuration is a plain value: copying one that has already created a
// client is safe. Middleware belongs to the *Configuration it was registered
// on, so the copy starts without it and registering on the copy does not
// change the original.
func TestConfigurationCopyAfterUse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	var hits atomic.Int32
	hook := client.MiddlewareFuncs{RequestFunc: func(*http.Request) error {
		hits.Add(1)
		return nil
	}}
	send := func(api *client.APIClient) {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, server.URL+"/ping", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := api.CallAPI(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}

	cfg := client.NewConfiguration().WithServerUrl(server.URL).WithMiddleware(hook)
	original := client.NewAPIClient(cfg)
	send(original)
	if got := hits.Load(); got != 1 {
		t.Fatalf("hook ran %d times for the original client, want 1", got)
	}

	copied := *cfg
	if copied.ServerURL != server.URL {
		t.Fatalf("copied ServerURL = %q, want %q", copied.ServerURL, server.URL)
	}
	send(client.NewAPIClient(&copied))
	if got := hits.Load(); got != 1 {
		t.Fatalf("a client created from a copy ran the original's hook: hits = %d, want 1", got)
	}

	copied.WithMiddleware(hook)
	send(client.NewAPIClient(&copied))
	if got := hits.Load(); got != 2 {
		t.Fatalf("hook registered on the copy ran %d times in total, want 2", got)
	}
	send(original)
	if got := hits.Load(); got != 3 {
		t.Fatalf("the original client stopped running its hook: hits = %d, want 3", got)
	}
}

func TestClientAndGeneratedRequestStayComparable(t *testing.T) {
	var left, right client.APIClient
	if left != right {
		t.Fatal("zero APIClient values should compare equal")
	}
	opts := client.CallOptions{}.WithHeader("X-Request-ID", "one")
	copied := opts
	if opts != copied {
		t.Fatal("a copied CallOptions value should compare equal to the original")
	}
	var reqLeft, reqRight usage.ApiGetEnterpriseAgentsUnitsUsageRequest
	if reqLeft != reqRight {
		t.Fatal("zero generated request values should compare equal")
	}
}
