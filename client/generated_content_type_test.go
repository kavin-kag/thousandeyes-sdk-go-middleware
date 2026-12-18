package client_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thousandeyes/thousandeyes-sdk-go/v4/client"
	"github.com/thousandeyes/thousandeyes-sdk-go/v4/usage"
)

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
