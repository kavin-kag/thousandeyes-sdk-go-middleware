package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestApplyCallOptionsHeadersAndAuth(t *testing.T) {
	cfg := NewConfiguration().WithAuthToken("configured-token")
	api := newRequestTestClient(cfg)
	headers := map[string]string{
		"Accept":       "application/hal+json,application/json,application/problem+json",
		"Content-Type": "application/json",
		"X-Trace":      "generated",
	}
	declared := []string{"application/json"}
	accepts := []string{"application/hal+json", "application/json", "application/problem+json"}

	req, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, `{"name":"n"}`, cloneMap(headers), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	opts := CallOptions{}.
		WithHeader("x-request-id", "abc").
		WithHeader("X-REQUEST-ID", "replaced").
		WithHeaderValues("X-Multi", "one", "two").
		WithContentType("application/json; charset=utf-8").
		WithAccept("application/json;q=0.9, application/hal+json").
		WithBearerToken("override-token")
	req, err = ApplyCallOptions(req, opts, OperationMedia{ContentTypes: declared, Accepts: accepts})
	if err != nil {
		t.Fatal(err)
	}
	if got := req.Header.Values("X-Request-ID"); len(got) != 1 || got[0] != "replaced" {
		t.Fatalf("X-Request-ID = %#v", got)
	}
	if got := req.Header.Values("X-Multi"); len(got) != 2 || got[0] != "one" || got[1] != "two" {
		t.Fatalf("X-Multi = %#v", got)
	}
	if got := req.Header.Get("X-Trace"); got != "generated" {
		t.Fatalf("X-Trace = %q", got)
	}
	if got := req.Header.Values("Authorization"); len(got) != 1 || got[0] != "Bearer override-token" {
		t.Fatalf("Authorization = %#v", got)
	}
	if got := req.Header.Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
	if headers["Content-Type"] != "application/json" || headers["X-Trace"] != "generated" {
		t.Fatalf("generated header template mutated: %#v", headers)
	}
	if cfg.AuthToken != "configured-token" {
		t.Fatal("shared configuration token changed")
	}
}

func TestAuthConflictDoesNotSendOrLeakToken(t *testing.T) {
	const secret = "conflict-secret"
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
	}))
	t.Cleanup(server.Close)
	cfg := NewConfiguration().WithAuthToken("configured")
	api := NewAPIClient(cfg)
	req, err := api.PrepareRequest(server.URL+"/roles", http.MethodGet, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	opts := CallOptions{}.WithBearerToken(secret).WithHeader("authorization", "Bearer raw")
	_, err = ApplyCallOptions(req, opts, OperationMedia{Accepts: []string{"application/json"}})
	if !errors.Is(err, ErrAuthConflict) {
		t.Fatalf("error = %v", err)
	}
	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "raw") {
		t.Fatalf("conflict error leaks credentials: %v", err)
	}
	if hits != 0 {
		t.Fatal("request was sent")
	}
}

func TestMediaTypeValidation(t *testing.T) {
	api := newRequestTestClient(NewConfiguration())
	media := OperationMedia{
		ContentTypes: []string{"application/json"},
		Accepts:      []string{"application/hal+json", "application/json", "application/problem+json"},
	}
	cases := []struct {
		name    string
		opts    CallOptions
		wantErr bool
	}{
		{name: "json charset", opts: CallOptions{}.WithContentType("application/json; charset=utf-8")},
		{name: "upper case header", opts: CallOptions{}.WithHeader("content-type", "Application/JSON")},
		{name: "xml", opts: CallOptions{}.WithContentType("application/xml"), wantErr: true},
		{name: "bad syntax", opts: CallOptions{}.WithContentType("application/json; charset"), wantErr: true},
		{name: "accept list", opts: CallOptions{}.WithAccept("application/json, application/problem+json")},
		{name: "accept params", opts: CallOptions{}.WithAccept("application/json;q=0.2")},
		{name: "accept xml", opts: CallOptions{}.WithAccept("application/xml"), wantErr: true},
		{name: "accept json utf-16", opts: CallOptions{}.WithAccept("application/json; charset=utf-16"), wantErr: true},
		{name: "accept json utf-16 header", opts: CallOptions{}.WithHeader("Accept", "application/json; charset=utf-16"), wantErr: true},
		{name: "accept json utf-8", opts: CallOptions{}.WithAccept("application/json; charset=utf-8")},
		{name: "accept syntax", opts: CallOptions{}.WithAccept("application/json,"), wantErr: true},
		{name: "accept second value", opts: CallOptions{}.WithHeaderValues("Accept", "application/json", "application/xml"), wantErr: true},
		{name: "content type second value", opts: CallOptions{}.WithHeaderValues("Content-Type", "application/json", "application/xml"), wantErr: true},
		{name: "quoted accept parameter", opts: CallOptions{}.WithAccept(`application/json; note="a,b"`)},
		{name: "empty declared content type", opts: CallOptions{}.WithContentType("application/json"), wantErr: true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			req, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, `{"name":"n"}`, map[string]string{
				"Content-Type": "application/json",
				"Accept":       "application/hal+json,application/json,application/problem+json",
			}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			mediaForCall := media
			if test.name == "empty declared content type" {
				mediaForCall.ContentTypes = nil
			}
			req, err = ApplyCallOptions(req, test.opts, mediaForCall)
			if test.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if test.name == "json charset" && req.Header.Get("Content-Type") != "application/json; charset=utf-8" {
				t.Fatalf("Content-Type = %q", req.Header.Get("Content-Type"))
			}
		})
	}

	req, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, `{"name":"n"}`, map[string]string{
		"Content-Type": "application/json",
		"Accept":       "application/hal+json,application/json,application/problem+json",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyCallOptions(req, CallOptions{}, media); err != nil {
		t.Fatal(err)
	}
	if got := req.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("default Content-Type = %q", got)
	}
	if got := req.Header.Get("Accept"); got != "application/hal+json,application/json,application/problem+json" {
		t.Fatalf("default Accept = %q", got)
	}
}

func TestCallOptionsDoNotShareState(t *testing.T) {
	base := CallOptions{}.WithHeader("X-A", "1")
	left := base.WithHeader("X-B", "left").WithBearerToken("left-token")
	right := base.WithHeader("X-B", "right").WithBearerToken("right-token")
	api := newRequestTestClient(NewConfiguration().WithAuthToken("configured"))
	build := func(opts CallOptions) *http.Request {
		t.Helper()
		req, err := api.PrepareRequest("https://example.test/item", http.MethodGet, nil, map[string]string{"X-A": "generated"}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		req, err = ApplyCallOptions(req, opts, OperationMedia{})
		if err != nil {
			t.Fatal(err)
		}
		return req
	}
	leftReq := build(left)
	rightReq := build(right)
	if leftReq.Header.Get("X-B") != "left" || rightReq.Header.Get("X-B") != "right" {
		t.Fatalf("headers leaked: %q %q", leftReq.Header.Get("X-B"), rightReq.Header.Get("X-B"))
	}
	if leftReq.Header.Get("Authorization") == rightReq.Header.Get("Authorization") {
		t.Fatal("tokens were not independent")
	}
}

func TestPerCallContextOverridesConfiguration(t *testing.T) {
	cfgCtx, cfgCancel := context.WithCancel(context.Background())
	defer cfgCancel()
	callCtx, callCancel := context.WithCancel(context.Background())
	defer callCancel()
	cfg := NewConfiguration()
	cfg.Context = cfgCtx
	api := newRequestTestClient(cfg)
	req, err := api.PrepareRequest("https://example.test/item", http.MethodGet, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if req.Context() != cfgCtx {
		t.Fatal("default context is not the configured context")
	}
	req, err = ApplyCallOptions(req, CallOptions{}.WithContext(callCtx), OperationMedia{})
	if err != nil {
		t.Fatal(err)
	}
	if req.Context() != callCtx {
		t.Fatal("per-call context did not replace the configured context")
	}
	if cfg.Context != cfgCtx {
		t.Fatal("shared configuration context changed")
	}
}

func TestMiddlewareCanChangeMediaTypeAfterValidation(t *testing.T) {
	var contentType string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contentType = r.Header.Get("Content-Type")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	cfg := NewConfiguration()
	cfg.HTTPClient = server.Client()
	cfg.WithMiddleware(MiddlewareFuncs{RequestFunc: func(r *http.Request) error {
		r.Header.Set("Content-Type", "application/xml")
		return nil
	}})
	api := NewAPIClient(cfg)
	req, err := api.PrepareRequest(server.URL+"/body", http.MethodPost, `{"name":"n"}`, map[string]string{"Content-Type": "application/json"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	req, err = ApplyCallOptions(req, CallOptions{}.WithContentType("application/json; charset=utf-8"), OperationMedia{ContentTypes: []string{"application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := api.CallAPI(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if contentType != "application/xml" {
		t.Fatalf("middleware Content-Type = %q", contentType)
	}
}

func TestSequentialCallsDoNotLeakHeaders(t *testing.T) {
	var seen []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get("X-Request-ID"))
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	cfg := NewConfiguration().WithAuthToken("configured-token")
	cfg.HTTPClient = server.Client()
	api := NewAPIClient(cfg)
	for _, id := range []string{"one", ""} {
		headers := map[string]string{}
		opts := CallOptions{}
		if id != "" {
			opts = opts.WithHeader("X-Request-ID", id)
		}
		req, err := api.PrepareRequest(server.URL+"/seq", http.MethodGet, nil, headers, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		req, err = ApplyCallOptions(req, opts, OperationMedia{Accepts: []string{"application/json"}})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := api.CallAPI(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	if seen[0] != "one" || seen[1] != "" {
		t.Fatalf("header leakage = %#v", seen)
	}
}

func TestConcurrentOptions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Echo", r.Header.Get("X-Request-ID")+"|"+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	cfg := NewConfiguration().WithAuthToken("configured")
	cfg.HTTPClient = server.Client()
	api := NewAPIClient(cfg)
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := string(rune('a' + i))
			token := "token-" + id
			req, err := api.PrepareRequest(server.URL+"/c", http.MethodGet, nil, nil, nil, nil)
			if err != nil {
				t.Error(err)
				return
			}
			req, err = ApplyCallOptions(req, CallOptions{}.WithHeader("X-Request-ID", id).WithBearerToken(token).WithContext(context.Background()), OperationMedia{})
			if err != nil {
				t.Error(err)
				return
			}
			resp, err := api.CallAPI(req)
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			if got, want := resp.Header.Get("X-Echo"), id+"|Bearer "+token; got != want {
				t.Errorf("echo = %q, want %q", got, want)
			}
		}(i)
	}
	wg.Wait()
}

func TestMultipleAuthorizationDoesNotSend(t *testing.T) {
	const first = "Bearer first-secret"
	const second = "Bearer second-secret"
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits++
	}))
	t.Cleanup(server.Close)
	body := &closeCounter{body: "unsent"}
	req, err := http.NewRequest(http.MethodPost, server.URL+"/roles", body)
	if err != nil {
		t.Fatal(err)
	}
	_, err = ApplyCallOptions(req, CallOptions{}.WithHeaderValues("Authorization", first, second), OperationMedia{})
	if !errors.Is(err, ErrMultipleAuthorization) {
		t.Fatalf("error = %v", err)
	}
	if strings.Contains(err.Error(), "first-secret") || strings.Contains(err.Error(), "second-secret") {
		t.Fatalf("error leaks credentials: %v", err)
	}
	if hits != 0 {
		t.Fatal("request was sent")
	}
	if got := body.closed.Load(); got != 1 {
		t.Fatalf("body close count = %d, want 1", got)
	}
}

func TestPerCallAuthorizationReplacesConfiguredToken(t *testing.T) {
	var got []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Header.Values("Authorization")...)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	api := NewAPIClient(NewConfiguration().WithAuthToken("configured-token"))
	req, err := api.PrepareRequest(server.URL+"/roles", http.MethodGet, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	req, err = ApplyCallOptions(req, CallOptions{}.WithHeader("Authorization", "Bearer raw-token"), OperationMedia{})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := api.CallAPI(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(got) != 1 || got[0] != "Bearer raw-token" {
		t.Fatalf("Authorization = %#v", got)
	}
}

func TestPerCallContextDeadlineStopsRetryWait(t *testing.T) {
	var hits atomic.Int32
	const callID = "deadline-stop"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Call-Id") == callID {
			hits.Add(1)
		}
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)
	cfg := NewConfiguration()
	cfg.HTTPClient = server.Client()
	// The wait is an hour, so a second attempt cannot be a short backoff.
	// The deadline is the only thing that can end the call.
	cfg.Retry = &RetryConfig{
		Backoff: func(time.Duration, time.Duration, int, *http.Response) time.Duration {
			return time.Hour
		},
	}
	api := NewAPIClient(cfg)
	// POST is not replayed by net/http. A GET can be sent twice inside one
	// attempt when the connection drops, which would look like a second try.
	req, err := api.PrepareRequest(server.URL+"/roles", http.MethodPost, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	req, err = ApplyCallOptions(req, CallOptions{}.WithContext(ctx), OperationMedia{})
	if err != nil {
		t.Fatal(err)
	}
	// Only requests from this call count. A stray HEAD from the machine
	// must not look like a second attempt.
	req.Header.Set("X-Call-Id", callID)
	done := make(chan error, 1)
	go func() {
		_, callErr := api.CallAPI(req)
		done <- callErr
	}()
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("per-call deadline did not stop the hour-long retry wait")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want deadline", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
}

func TestContentTypeCharsetAndSingleValue(t *testing.T) {
	api := newRequestTestClient(NewConfiguration())
	media := OperationMedia{
		ContentTypes: []string{"application/json", "application/xml"},
		Accepts:      []string{"application/json"},
	}
	cases := []struct {
		name    string
		method  string
		body    interface{}
		opts    CallOptions
		wantErr string
		wantCT  string
	}{
		{
			name:   "json",
			method: http.MethodPost,
			body:   `{"name":"n"}`,
			opts:   CallOptions{}.WithContentType("application/json"),
			wantCT: "application/json",
		},
		{
			name:   "json utf-8",
			method: http.MethodPost,
			body:   `{"name":"n"}`,
			opts:   CallOptions{}.WithContentType("application/json; charset=utf-8"),
			wantCT: "application/json; charset=utf-8",
		},
		{
			name:    "json utf-16",
			method:  http.MethodPost,
			body:    `{"name":"n"}`,
			opts:    CallOptions{}.WithContentType("application/json; charset=utf-16"),
			wantErr: "charset",
		},
		{
			name:    "multiple content types",
			method:  http.MethodPost,
			body:    `{"name":"n"}`,
			opts:    CallOptions{}.WithHeaderValues("Content-Type", "application/json", "application/json; charset=utf-8"),
			wantErr: "exactly one value",
		},
		{
			name:    "xml after json body",
			method:  http.MethodPost,
			body:    `{"name":"n"}`,
			opts:    CallOptions{}.WithContentType("application/xml"),
			wantErr: "cannot encode",
		},
		{
			name:    "declared xml still rejected for a json body",
			method:  http.MethodPost,
			body:    struct{ Name string }{Name: "n"},
			opts:    CallOptions{}.WithHeader("Content-Type", "application/xml"),
			wantErr: "cannot encode",
		},
		{
			name:   "no body json utf-8",
			method: http.MethodGet,
			opts:   CallOptions{}.WithContentType("application/json; charset=utf-8"),
			wantCT: "application/json; charset=utf-8",
		},
		{
			name:    "no body utf-16",
			method:  http.MethodGet,
			opts:    CallOptions{}.WithContentType("application/json; charset=utf-16"),
			wantErr: "charset",
		},
		{
			name:    "no body xml",
			method:  http.MethodGet,
			opts:    CallOptions{}.WithContentType("application/xml"),
			wantErr: "cannot encode",
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			headers := map[string]string{}
			if test.body != nil {
				headers["Content-Type"] = "application/json"
			}
			req, err := api.PrepareRequest("https://example.test/roles", test.method, test.body, headers, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			req, err = ApplyCallOptions(req, test.opts, media)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("error = %v, want substring %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := req.Header.Get("Content-Type"); got != test.wantCT {
				t.Fatalf("Content-Type = %q, want %q", got, test.wantCT)
			}
			if len(req.Header.Values("Content-Type")) != 1 {
				t.Fatalf("Content-Type values = %v", req.Header.Values("Content-Type"))
			}
		})
	}
}

func TestRawJSONBodyRejectsNonUTF8Charset(t *testing.T) {
	api := newRequestTestClient(NewConfiguration())
	bodies := []interface{}{
		`{"name":"n"}`,
		[]byte(`{"name":"n"}`),
		strings.NewReader(`{"name":"n"}`),
	}
	for _, body := range bodies {
		_, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, body, map[string]string{
			"Content-Type": "application/json; charset=utf-16",
		}, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "charset") {
			t.Fatalf("body %T error = %v, want charset rejection", body, err)
		}
	}

	req, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, `{"name":"n"}`, map[string]string{
		"Content-Type": "application/json; charset=utf-8",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := req.Header.Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}

	req, err = api.PrepareRequest("https://example.test/roles", http.MethodPost, "plain", map[string]string{
		"Content-Type": "text/plain; charset=utf-16",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := req.Header.Get("Content-Type"); got != "text/plain; charset=utf-16" {
		t.Fatalf("Content-Type = %q", got)
	}
}

func TestStructuredXMLIsRejectedBeforeEncoding(t *testing.T) {
	api := newRequestTestClient(NewConfiguration())
	_, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, struct{ Name string }{Name: "n"}, map[string]string{
		"Content-Type": "application/xml",
	}, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "cannot be encoded") {
		t.Fatalf("error = %v", err)
	}

	req, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, struct{ Name string }{Name: "n"}, map[string]string{
		"Content-Type": "application/json; charset=utf-8",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := req.Header.Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
}

func TestDeclaredXMLIsRejected(t *testing.T) {
	api := newRequestTestClient(NewConfiguration())
	listed := OperationMedia{
		ContentTypes: []string{"application/json", "application/xml"},
		Accepts:      []string{"application/json", "application/xml", "application/problem+json"},
	}
	overrides := []CallOptions{
		CallOptions{}.WithContentType("application/xml"),
		CallOptions{}.WithHeader("Content-Type", "application/xml"),
		CallOptions{}.WithAccept("application/xml"),
		CallOptions{}.WithAccept("application/json, application/xml"),
		CallOptions{}.WithHeader("Accept", "application/xml"),
	}
	for _, opts := range overrides {
		req, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, `{"name":"n"}`, map[string]string{
			"Content-Type": "application/json",
			"Accept":       "application/json",
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = ApplyCallOptions(req, opts, listed); err == nil || !strings.Contains(err.Error(), "cannot ") {
			t.Fatalf("error = %v", err)
		}
		if got := req.Header.Get("Content-Type"); got != "application/json" {
			t.Fatalf("failed override changed Content-Type to %q", got)
		}
	}

	req, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, `{"name":"n"}`, map[string]string{
		"Content-Type": "application/json",
		"Accept":       "application/json",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	req, err = ApplyCallOptions(req, CallOptions{}.WithAccept("application/json, application/problem+json;q=0.2"), listed)
	if err != nil {
		t.Fatal(err)
	}
	if got := req.Header.Get("Accept"); got != "application/json, application/problem+json;q=0.2" {
		t.Fatalf("Accept = %q", got)
	}
}

func TestMixedCaseAuthorizationIsOneHeader(t *testing.T) {
	api := newRequestTestClient(NewConfiguration().WithAuthToken("configured-token"))
	req, err := api.PrepareRequest("https://example.test/roles", http.MethodGet, nil, map[string]string{
		"authorization": "Bearer from-operation",
		"x-request-id":  "generated",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	assertSingleHeader(t, req.Header, "Authorization", "Bearer from-operation")
	assertSingleHeader(t, req.Header, "X-Request-Id", "generated")

	req.Header = http.Header{
		"authorization": []string{"Bearer lower"},
		"Authorization": []string{"Bearer upper"},
		"x-request-id":  []string{"old"},
	}
	req, err = ApplyCallOptions(req, CallOptions{}.
		WithHeader("AUTHORIZATION", "Bearer once").
		WithHeader("x-request-id", "new"), OperationMedia{})
	if err != nil {
		t.Fatal(err)
	}
	assertSingleHeader(t, req.Header, "Authorization", "Bearer once")
	assertSingleHeader(t, req.Header, "X-Request-Id", "new")
}

func assertSingleHeader(t *testing.T, header http.Header, name, want string) {
	t.Helper()
	canonical := http.CanonicalHeaderKey(name)
	var keys []string
	var values []string
	for key, current := range header {
		if http.CanonicalHeaderKey(key) == canonical {
			keys = append(keys, key)
			values = append(values, current...)
		}
	}
	if len(keys) != 1 || keys[0] != canonical || len(values) != 1 || values[0] != want {
		t.Fatalf("%s keys=%v values=%v, want one %s %q", name, keys, values, canonical, want)
	}
}

func cloneMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// The SDK decodes JSON as UTF-8 only. An Accept override that asks for any
// other JSON charset is rejected before a request is sent, in every form the
// header can take.
func TestAcceptCharsetPolicy(t *testing.T) {
	api := newRequestTestClient(NewConfiguration())
	media := OperationMedia{
		ContentTypes: []string{"application/json"},
		Accepts:      []string{"application/hal+json", "application/json", "application/problem+json"},
	}
	const defaultAccept = "application/hal+json,application/json,application/problem+json"
	newRequest := func(t *testing.T) *http.Request {
		t.Helper()
		req, err := api.PrepareRequest("https://example.test/roles", http.MethodPost, `{"name":"n"}`, map[string]string{
			"Content-Type": "application/json",
			"Accept":       defaultAccept,
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return req
	}

	const charsetReason = "is not supported for JSON"
	rejected := []struct {
		name   string
		accept []string
		// reason is set when the charset policy rejects the value. It is empty
		// when the value is rejected earlier, for example as invalid syntax.
		reason string
	}{
		{name: "utf-16", accept: []string{"application/json; charset=utf-16"}, reason: charsetReason},
		{name: "upper case", accept: []string{"application/json; charset=UTF-16"}, reason: charsetReason},
		{name: "quoted", accept: []string{`application/json; charset="utf-16"`}, reason: charsetReason},
		{name: "utf-16le", accept: []string{"application/json; charset=utf-16le"}, reason: charsetReason},
		{name: "utf-16be", accept: []string{"application/json; charset=utf-16be"}, reason: charsetReason},
		{name: "utf-32", accept: []string{"application/json; charset=utf-32"}, reason: charsetReason},
		{name: "iso-8859-1", accept: []string{"application/json; charset=iso-8859-1"}, reason: charsetReason},
		{name: "empty charset", accept: []string{`application/json; charset=""`}, reason: charsetReason},
		{name: "after q", accept: []string{"application/json; q=0.9; charset=utf-16"}, reason: charsetReason},
		{name: "hal+json", accept: []string{"application/hal+json; charset=utf-16"}, reason: charsetReason},
		{name: "problem+json", accept: []string{"application/problem+json; charset=utf-16"}, reason: charsetReason},
		{name: "later list entry", accept: []string{"application/json, application/problem+json; charset=utf-16"}, reason: charsetReason},
		{name: "later header line", accept: []string{"application/json", "application/json; charset=utf-16"}, reason: charsetReason},
		{name: "extended parameter", accept: []string{"application/json; charset*=UTF-8''utf-16"}, reason: charsetReason},
		{name: "duplicate parameter", accept: []string{"application/json; charset=utf-8; charset=utf-16"}},
		{name: "charset without value", accept: []string{"application/json; charset"}},
	}
	for _, test := range rejected {
		t.Run("rejects "+test.name, func(t *testing.T) {
			req := newRequest(t)
			_, err := ApplyCallOptions(req, CallOptions{}.WithHeaderValues("Accept", test.accept...), media)
			if err == nil {
				t.Fatalf("Accept %q was accepted", test.accept)
			}
			if test.reason != "" && !strings.Contains(err.Error(), test.reason) {
				t.Fatalf("error = %v, want it to contain %q", err, test.reason)
			}
			if got := req.Header.Get("Accept"); got != defaultAccept {
				t.Fatalf("a rejected call changed Accept to %q", got)
			}
		})
	}

	accepted := []struct {
		name   string
		accept []string
	}{
		{name: "no charset", accept: []string{"application/json"}},
		{name: "utf-8", accept: []string{"application/json; charset=utf-8"}},
		{name: "upper case", accept: []string{"application/json; charset=UTF-8"}},
		{name: "quoted", accept: []string{`application/json; charset="utf-8"`}},
		{name: "with q", accept: []string{"application/json; charset=utf-8; q=0.5"}},
		{name: "list", accept: []string{"application/hal+json; charset=utf-8, application/json;q=0.2"}},
		{name: "header lines", accept: []string{"application/json", "application/problem+json; charset=utf-8"}},
	}
	for _, test := range accepted {
		t.Run("accepts "+test.name, func(t *testing.T) {
			got, err := ApplyCallOptions(newRequest(t), CallOptions{}.WithHeaderValues("Accept", test.accept...), media)
			if err != nil {
				t.Fatal(err)
			}
			if values := got.Header.Values("Accept"); !slices.Equal(values, test.accept) {
				t.Fatalf("Accept = %q, want %q", values, test.accept)
			}
		})
	}
}

func TestEmptyAuthorizationIsRejected(t *testing.T) {
	cases := []struct {
		name string
		opts CallOptions
	}{
		{name: "empty bearer token", opts: CallOptions{}.WithBearerToken("")},
		{name: "blank bearer token", opts: CallOptions{}.WithBearerToken(" \t")},
		{name: "empty Authorization header", opts: CallOptions{}.WithHeader("Authorization", "")},
		{name: "blank lower-case Authorization header", opts: CallOptions{}.WithHeader("authorization", "  ")},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			body := &closeCounter{body: "unsent"}
			req, err := http.NewRequest(http.MethodPost, "https://example.test/roles", body)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer configured-token")
			_, err = ApplyCallOptions(req, test.opts, OperationMedia{})
			if !errors.Is(err, ErrEmptyAuthorization) {
				t.Fatalf("error = %v, want ErrEmptyAuthorization", err)
			}
			if got := body.closed.Load(); got != 1 {
				t.Fatalf("body close count = %d, want 1", got)
			}
			if got := req.Header.Values("Authorization"); len(got) != 1 || got[0] != "Bearer configured-token" {
				t.Fatalf("Authorization = %q, want the configured token unchanged", got)
			}
		})
	}

	req, err := http.NewRequest(http.MethodGet, "https://example.test/roles", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = ApplyCallOptions(req, CallOptions{}.WithBearerToken("").WithHeader("Authorization", "Bearer raw"), OperationMedia{})
	if !errors.Is(err, ErrAuthConflict) {
		t.Fatalf("error = %v, want ErrAuthConflict before the empty-token check", err)
	}
}

// The SDK decodes only JSON, so a media range that also allows other types is
// rejected in every position and through every way of setting the header.
func TestMediaRangesAreRejected(t *testing.T) {
	api := newRequestTestClient(NewConfiguration())
	media := OperationMedia{
		ContentTypes: []string{"application/json"},
		Accepts:      []string{"application/hal+json", "application/json", "application/problem+json"},
	}
	const defaultAccept = "application/hal+json,application/json,application/problem+json"
	cases := []struct {
		name string
		opts CallOptions
	}{
		{name: "accept any", opts: CallOptions{}.WithAccept("*/*")},
		{name: "accept any application type", opts: CallOptions{}.WithAccept("application/*")},
		{name: "low-priority fallback in a list", opts: CallOptions{}.WithAccept("application/json, */*;q=0.1")},
		{name: "excluded with q=0 through WithHeader", opts: CallOptions{}.WithHeader("accept", "application/json;q=1, */*;q=0")},
		{name: "second header line", opts: CallOptions{}.WithHeaderValues("Accept", "application/json", "*/*")},
		{name: "content type", opts: CallOptions{}.WithContentType("*/*")},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			req, err := api.PrepareRequest("https://example.test/roles", http.MethodGet, nil, map[string]string{
				"Accept": defaultAccept,
			}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = ApplyCallOptions(req, test.opts, media)
			if err == nil || !strings.Contains(err.Error(), "media range") {
				t.Fatalf("error = %v, want a media range rejection", err)
			}
			if got := req.Header.Get("Accept"); got != defaultAccept {
				t.Fatalf("a rejected call changed Accept to %q", got)
			}
		})
	}
}
