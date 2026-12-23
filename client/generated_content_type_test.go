package client_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thousandeyes/thousandeyes-sdk-go/v5/client"
	"github.com/thousandeyes/thousandeyes-sdk-go/v5/usage"
)

// mediaTypeServer records the media-type headers of the last request.
type mediaTypeServer struct {
	*httptest.Server
	mu          sync.Mutex
	contentType string
	accept      string
}

func newMediaTypeServer(t *testing.T) *mediaTypeServer {
	t.Helper()
	server := &mediaTypeServer{}
	server.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		server.mu.Lock()
		server.contentType = r.Header.Get("Content-Type")
		server.accept = r.Header.Get("Accept")
		server.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			_, _ = io.WriteString(w, `{"organizations":[]}`)
			return
		}
		_, _ = io.WriteString(w, enterpriseAgentsPage("", "1", "page-1"))
	}))
	t.Cleanup(server.Close)
	return server
}

func (s *mediaTypeServer) sent() (contentType, accept string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.contentType, s.accept
}

func (s *mediaTypeServer) apiClient() *client.APIClient {
	cfg := client.NewConfiguration().
		WithServerUrl(s.URL).
		WithAuthToken("test-token").
		WithRetry(client.RetryConfig{Disabled: true})
	cfg.HTTPClient = s.Client()
	return client.NewAPIClient(cfg)
}

func TestGeneratedDefaultsWithoutOverrides(t *testing.T) {
	server := newMediaTypeServer(t)
	api := server.apiClient()

	quotas := (*usage.QuotasAPIService)(&api.Common)
	if _, _, err := quotas.AssignOrganizationsQuotas().
		QuotasAssignRequest(*usage.NewQuotasAssignRequest()).
		Execute(); err != nil {
		t.Fatalf("POST Execute() error = %v", err)
	}
	if contentType, accept := server.sent(); contentType != "application/json" || accept != defaultAccept {
		t.Fatalf("POST sent Content-Type %q and Accept %q, want application/json and %q", contentType, accept, defaultAccept)
	}

	usageAPI := (*usage.UsageAPIService)(&api.Common)
	if _, _, err := usageAPI.GetEnterpriseAgentsUnitsUsage().Execute(); err != nil {
		t.Fatalf("GET Execute() error = %v", err)
	}
	if contentType, accept := server.sent(); contentType != "" || accept != defaultAccept {
		t.Fatalf("GET sent Content-Type %q and Accept %q, want no Content-Type and %q", contentType, accept, defaultAccept)
	}
}

func TestGeneratedCompatibleAcceptLists(t *testing.T) {
	server := newMediaTypeServer(t)
	usageAPI := (*usage.UsageAPIService)(&server.apiClient().Common)

	tests := []struct {
		name string
		opts client.CallOptions
		want string
	}{
		{
			name: "dedicated option",
			opts: client.CallOptions{}.WithAccept("application/hal+json, application/json;q=0.9"),
			want: "application/hal+json, application/json;q=0.9",
		},
		{
			name: "general header",
			opts: client.CallOptions{}.WithHeader("accept", "application/problem+json;q=0.1, application/json; charset=utf-8"),
			want: "application/problem+json;q=0.1, application/json; charset=utf-8",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, _, err := usageAPI.GetEnterpriseAgentsUnitsUsage().Options(test.opts).Execute(); err != nil {
				t.Fatalf("Execute() error = %v", err)
			}
			if _, accept := server.sent(); accept != test.want {
				t.Fatalf("Accept = %q, want %q", accept, test.want)
			}
		})
	}
}

func TestGeneratedContentTypeOverrides(t *testing.T) {
	const compatible = "application/json; charset=utf-8"
	const incompatible = "application/xml"

	cases := []struct {
		name        string
		opts        client.CallOptions
		wantSent    string
		wantErrPart string
	}{
		{
			name:     "compatible dedicated option",
			opts:     client.CallOptions{}.WithContentType(compatible),
			wantSent: compatible,
		},
		{
			name:     "compatible general header",
			opts:     client.CallOptions{}.WithHeader("Content-Type", compatible),
			wantSent: compatible,
		},
		{
			name:        "incompatible dedicated option",
			opts:        client.CallOptions{}.WithContentType(incompatible),
			wantErrPart: "Content-Type",
		},
		{
			name:        "incompatible general header",
			opts:        client.CallOptions{}.WithHeader("Content-Type", incompatible),
			wantErrPart: "Content-Type",
		},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			var hits atomic.Int32
			var gotType string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				gotType = r.Header.Get("Content-Type")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `{"organizations":[]}`)
			}))
			t.Cleanup(server.Close)

			cfg := client.NewConfiguration().
				WithServerUrl(server.URL).
				WithAuthToken("test-token").
				WithRetry(client.RetryConfig{Disabled: true})
			cfg.HTTPClient = server.Client()
			api := (*usage.QuotasAPIService)(&client.NewAPIClient(cfg).Common)

			_, resp, err := api.AssignOrganizationsQuotas().
				QuotasAssignRequest(*usage.NewQuotasAssignRequest()).
				Options(test.opts).
				Execute()
			if resp != nil {
				resp.Body.Close()
			}

			if test.wantErrPart != "" {
				if err == nil {
					t.Fatal("expected error before HTTP")
				}
				if !strings.Contains(err.Error(), test.wantErrPart) {
					t.Fatalf("error = %v, want it to mention %q", err, test.wantErrPart)
				}
				if hits.Load() != 0 {
					t.Fatalf("HTTP hits = %d, want 0 (fail before sending)", hits.Load())
				}
				return
			}
			if err != nil {
				t.Fatalf("Execute() error = %v", err)
			}
			if hits.Load() != 1 {
				t.Fatalf("HTTP hits = %d, want 1", hits.Load())
			}
			if gotType != test.wantSent {
				t.Fatalf("Content-Type = %q, want %q", gotType, test.wantSent)
			}
		})
	}
}

func TestGeneratedContentTypeMiddlewareAfterValidation(t *testing.T) {
	var hits atomic.Int32
	var gotType string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		gotType = r.Header.Get("Content-Type")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"organizations":[]}`)
	}))
	t.Cleanup(server.Close)

	cfg := client.NewConfiguration().
		WithServerUrl(server.URL).
		WithAuthToken("test-token").
		WithRetry(client.RetryConfig{Disabled: true}).
		WithMiddleware(client.MiddlewareFuncs{
			RequestFunc: func(r *http.Request) error {
				r.Header.Set("Content-Type", "application/xml")
				return nil
			},
		})
	cfg.HTTPClient = server.Client()
	api := (*usage.QuotasAPIService)(&client.NewAPIClient(cfg).Common)

	_, resp, err := api.AssignOrganizationsQuotas().
		QuotasAssignRequest(*usage.NewQuotasAssignRequest()).
		Options(client.CallOptions{}.WithContentType("application/json; charset=utf-8")).
		Execute()
	if resp != nil {
		resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("HTTP hits = %d, want 1", hits.Load())
	}
	if gotType != "application/xml" {
		t.Fatalf("Content-Type after middleware = %q, want application/xml", gotType)
	}
}

func TestGeneratedAcceptUtf16FailsBeforeHTTP(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
	}))
	t.Cleanup(server.Close)

	cfg := client.NewConfiguration().
		WithServerUrl(server.URL).
		WithAuthToken("test-token").
		WithRetry(client.RetryConfig{Disabled: true})
	cfg.HTTPClient = server.Client()
	api := (*usage.UsageAPIService)(&client.NewAPIClient(cfg).Common)

	for _, opts := range []client.CallOptions{
		client.CallOptions{}.WithAccept("application/json; charset=utf-16"),
		client.CallOptions{}.WithHeader("Accept", "application/json; charset=utf-16"),
	} {
		_, resp, err := api.GetEnterpriseAgentsUnitsUsage().Options(opts).Execute()
		if resp != nil {
			resp.Body.Close()
		}
		if err == nil {
			t.Fatal("expected Accept charset=utf-16 to fail before HTTP")
		}
		if !strings.Contains(err.Error(), "charset") {
			t.Fatalf("error = %v, want charset", err)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("HTTP hits = %d, want 0", hits.Load())
	}
}
