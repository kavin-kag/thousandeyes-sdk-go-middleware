package client_test

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/thousandeyes/thousandeyes-sdk-go/v5/client"
	"github.com/thousandeyes/thousandeyes-sdk-go/v5/usage"
)

// A response hook written like the README example inspects a body longer than
// DefaultPeekLimit, and the generated operation still decodes the whole body.
func TestGeneratedOperationDecodesABodyLongerThanThePeekLimit(t *testing.T) {
	name := strings.Repeat("a", int(2*client.DefaultPeekLimit))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, enterpriseAgentsPage("", "1", name))
	}))
	t.Cleanup(server.Close)

	var mu sync.Mutex
	var inspected int
	var peekErr error
	cfg := client.NewConfiguration().
		WithServerUrl(server.URL).
		WithAuthToken("test-token").
		WithMiddleware(client.MiddlewareFuncs{
			ResponseFunc: func(_ *http.Request, resp *http.Response, err error) (*http.Response, error) {
				if resp != nil {
					body, bodyErr := client.PeekResponseBody(resp, client.DefaultPeekLimit)
					mu.Lock()
					inspected, peekErr = len(body), bodyErr
					mu.Unlock()
					if bodyErr != nil && !errors.Is(bodyErr, client.ErrPeekLimitExceeded) {
						return resp, bodyErr
					}
				}
				return resp, err
			},
		})
	cfg.HTTPClient = server.Client()
	api := (*usage.UsageAPIService)(&client.NewAPIClient(cfg).Common)

	page, resp, err := api.GetEnterpriseAgentsUnitsUsage().Execute()

	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := page.GetBreakdowns()[0].GetAccountGroupName(); got != name {
		t.Fatalf("decoded account group name has %d bytes, want %d", len(got), len(name))
	}
	mu.Lock()
	defer mu.Unlock()
	if int64(inspected) != client.DefaultPeekLimit || !errors.Is(peekErr, client.ErrPeekLimitExceeded) {
		t.Fatalf("hook inspected %d bytes with %v, want %d bytes and ErrPeekLimitExceeded",
			inspected, peekErr, client.DefaultPeekLimit)
	}
}
