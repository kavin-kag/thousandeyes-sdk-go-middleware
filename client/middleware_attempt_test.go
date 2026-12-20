package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestConcurrentCallsThroughMiddlewareStayIsolated(t *testing.T) {
	const calls = 16
	var mu sync.Mutex
	attempts := make(map[string]int, calls)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		mu.Lock()
		attempts[id]++
		n := attempts[id]
		mu.Unlock()
		if n == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("X-Echo-ID", id)
		w.Header().Set("X-Echo-Hook", strings.Join(r.Header.Values("X-Hook-ID"), ","))
		w.Header().Set("X-Echo-Auth", r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	cfg := NewConfiguration().WithAuthToken("configured-token")
	cfg.HTTPClient = server.Client()
	cfg.Retry = fastRetry(1)
	api := NewAPIClient(cfg)
	var requestHooks, responseHooks atomic.Int32
	api.Use(MiddlewareFuncs{
		RequestFunc: func(r *http.Request) error {
			requestHooks.Add(1)
			r.Header.Add("X-Hook-ID", r.Header.Get("X-Request-ID"))
			return nil
		},
		ResponseFunc: func(r *http.Request, resp *http.Response, err error) (*http.Response, error) {
			responseHooks.Add(1)
			if resp != nil && resp.StatusCode == http.StatusNoContent && resp.Header.Get("X-Echo-ID") != r.Header.Get("X-Request-ID") {
				t.Errorf("the response for %q reached the hook for %q", resp.Header.Get("X-Echo-ID"), r.Header.Get("X-Request-ID"))
			}
			return resp, err
		},
	})

	var wg sync.WaitGroup
	for i := 0; i < calls; i++ {
		id, token := fmt.Sprintf("id-%02d", i), fmt.Sprintf("token-%02d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, err := api.PrepareRequest(server.URL+"/concurrent", http.MethodGet, nil, nil, nil, nil)
			if err != nil {
				t.Error(err)
				return
			}
			req, err = ApplyCallOptions(req, CallOptions{}.WithHeader("X-Request-ID", id).WithBearerToken(token), OperationMedia{})
			if err != nil {
				t.Error(err)
				return
			}
			resp, err := api.CallAPI(req)
			if err != nil {
				t.Errorf("%s: CallAPI() error = %v", id, err)
				return
			}
			defer resp.Body.Close()
			if got := resp.Header.Get("X-Echo-Hook"); got != id {
				t.Errorf("%s: hook header on the retry = %q, want only this call's value", id, got)
			}
			if got := resp.Header.Get("X-Echo-Auth"); got != "Bearer "+token {
				t.Errorf("%s: Authorization = %q, want this call's token", id, got)
			}
		}()
	}
	wg.Wait()

	if got := requestHooks.Load(); got != 2*calls {
		t.Errorf("request hooks = %d, want %d (two attempts per call)", got, 2*calls)
	}
	if got := responseHooks.Load(); got != 2*calls {
		t.Errorf("response hooks = %d, want %d", got, 2*calls)
	}
}

// A request hook may change one attempt on purpose. The next attempt starts
// again from the original request and body.
func TestHookChangesDoNotCarryIntoTheNextAttempt(t *testing.T) {
	const changed = "body from the first attempt's hook"
	server := newAttemptServer(t, func(attempt int, w http.ResponseWriter) {
		if attempt == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	cfg := NewConfiguration()
	cfg.Retry = fastRetry(1)
	api := NewAPIClient(cfg)
	var hookRuns atomic.Int32
	api.Use(MiddlewareFuncs{RequestFunc: func(r *http.Request) error {
		if hookRuns.Add(1) == 1 {
			r.Body = io.NopCloser(strings.NewReader(changed))
			r.ContentLength = int64(len(changed))
			r.Header.Set("X-First-Attempt-Only", "yes")
		}
		return nil
	}})

	response, err := call(t, api, context.Background(), http.MethodPost, server.URL, "original body")
	if err != nil || response.StatusCode != http.StatusNoContent {
		t.Fatalf("CallAPI() = %v, %v, want 204 after one retry", response, err)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if len(server.bodies) != 2 || server.bodies[0] != changed || server.bodies[1] != "original body" {
		t.Fatalf("bodies = %q, want the hook's body and then the original body", server.bodies)
	}
	if got := server.headers[0].Get("X-First-Attempt-Only"); got != "yes" {
		t.Fatalf("first attempt header = %q, want yes", got)
	}
	if got := server.headers[1].Values("X-First-Attempt-Only"); len(got) != 0 {
		t.Fatalf("second attempt header = %q, want none", got)
	}
}

// Request and Response receive the same *http.Request for one attempt, so a
// hook can keep per-attempt state, such as a start time, keyed by it.
func TestResponseHookReceivesTheRequestOfItsAttempt(t *testing.T) {
	t.Run("across a retry", func(t *testing.T) {
		server := newAttemptServer(t, func(attempt int, w http.ResponseWriter) {
			if attempt == 1 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
		cfg := NewConfiguration()
		cfg.Retry = fastRetry(1)
		api := NewAPIClient(cfg)
		var mu sync.Mutex
		var requests, responses []*http.Request
		api.Use(MiddlewareFuncs{
			RequestFunc: func(r *http.Request) error {
				mu.Lock()
				requests = append(requests, r)
				mu.Unlock()
				return nil
			},
			ResponseFunc: func(r *http.Request, resp *http.Response, err error) (*http.Response, error) {
				mu.Lock()
				responses = append(responses, r)
				mu.Unlock()
				return resp, err
			},
		})

		if _, err := call(t, api, context.Background(), http.MethodGet, server.URL, ""); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(requests) != 2 || len(responses) != 2 {
			t.Fatalf("request hooks = %d, response hooks = %d, want 2 each", len(requests), len(responses))
		}
		for i := range requests {
			if requests[i] != responses[i] {
				t.Fatalf("attempt %d: Response received a different *http.Request than Request", i+1)
			}
		}
		if requests[0] == requests[1] {
			t.Fatal("both attempts used the same *http.Request")
		}
	})

	t.Run("while unwinding a failed request hook", func(t *testing.T) {
		stop := errors.New("stop")
		var fromRequest, fromResponse *http.Request
		cfg := NewConfiguration()
		cfg.HTTPClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			t.Error("the transport ran after a request hook failed")
			return nil, errors.New("unexpected")
		})}
		api := NewAPIClient(cfg)
		api.Use(
			MiddlewareFuncs{
				RequestFunc: func(r *http.Request) error {
					fromRequest = r
					return nil
				},
				ResponseFunc: func(r *http.Request, resp *http.Response, err error) (*http.Response, error) {
					fromResponse = r
					return resp, err
				},
			},
			MiddlewareFuncs{RequestFunc: func(*http.Request) error { return stop }},
		)
		if _, err := call(t, api, context.Background(), http.MethodGet, "https://example.test/stop", ""); !errors.Is(err, stop) {
			t.Fatalf("CallAPI() error = %v, want the request hook error", err)
		}
		if fromRequest == nil || fromRequest != fromResponse {
			t.Fatal("the unwound Response did not receive the request its Request hook saw")
		}
	})
}
