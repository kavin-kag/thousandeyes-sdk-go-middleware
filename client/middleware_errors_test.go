package client

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestResponseHookNilResponseAndNilErrorStopsTheCall(t *testing.T) {
	configs := map[string]*RetryConfig{
		"retries enabled":  nil,
		"retries disabled": {Disabled: true},
	}
	for name, retry := range configs {
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			t.Cleanup(server.Close)
			cfg := NewConfiguration()
			cfg.Retry = retry
			cfg.HTTPClient = server.Client()
			cfg.WithMiddleware(MiddlewareFuncs{
				ResponseFunc: func(_ *http.Request, resp *http.Response, _ error) (*http.Response, error) {
					if resp != nil {
						resp.Body.Close()
					}
					return nil, nil
				},
			})
			api := NewAPIClient(cfg)
			req, err := api.PrepareRequest(server.URL+"/nil", http.MethodGet, nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}

			resp, err := api.CallAPI(req)
			if resp != nil {
				t.Fatal("expected no response")
			}
			if !errors.Is(err, ErrNilHookResponse) {
				t.Fatalf("error = %v, want ErrNilHookResponse", err)
			}
			if strings.Contains(err.Error(), "RoundTripper") {
				t.Fatalf("error = %v, want no SDK-internal type in the message", err)
			}
			if got := hits.Load(); got != 1 {
				t.Fatalf("attempts = %d, want 1", got)
			}
		})
	}
}

func TestResponseHookNilResponseOnReplacedClient(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	api := NewAPIClient(NewConfiguration())
	api.Use(MiddlewareFuncs{
		ResponseFunc: func(_ *http.Request, resp *http.Response, _ error) (*http.Response, error) {
			if resp != nil {
				resp.Body.Close()
			}
			return nil, nil
		},
	})
	api.GetConfig().HTTPClient = server.Client()
	req, err := http.NewRequest(http.MethodGet, server.URL+"/nil", nil)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := api.CallAPI(req)
	if resp != nil {
		t.Fatal("expected no response")
	}
	if !errors.Is(err, ErrNilHookResponse) {
		t.Fatalf("error = %v, want ErrNilHookResponse", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
}

func TestRequestHookFailureHasNoRetrySummary(t *testing.T) {
	hookErr := errors.New("stop before send")
	for _, failAt := range []int32{1, 2} {
		t.Run(fmt.Sprintf("fails on attempt %d", failAt), func(t *testing.T) {
			var hits, attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			t.Cleanup(server.Close)
			cfg := NewConfiguration()
			cfg.HTTPClient = server.Client()
			cfg.Retry = &RetryConfig{MaxRetries: 3, WaitMin: time.Millisecond, WaitMax: 2 * time.Millisecond}
			cfg.WithMiddleware(MiddlewareFuncs{
				RequestFunc: func(*http.Request) error {
					if attempts.Add(1) == failAt {
						return hookErr
					}
					return nil
				},
			})
			api := NewAPIClient(cfg)
			req, err := api.PrepareRequest(server.URL+"/hook", http.MethodGet, nil, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}

			resp, err := api.CallAPI(req)
			if resp != nil {
				t.Fatal("expected no response")
			}
			if !errors.Is(err, hookErr) {
				t.Fatalf("error = %v, want the request-hook error", err)
			}
			var urlErr *url.Error
			if !errors.As(err, &urlErr) {
				t.Fatalf("error = %T %v, want *url.Error", err, err)
			}
			if strings.Contains(err.Error(), "giving up") {
				t.Fatalf("error = %v, want no retry summary for an attempt that was not sent", err)
			}
			if got, want := hits.Load(), failAt-1; got != want {
				t.Fatalf("requests sent = %d, want %d", got, want)
			}
		})
	}
}

// Passing a transport error through unchanged keeps the retry decision, even
// when the error's concrete type cannot be compared with ==.
func TestNonComparableTransportErrorPassedThroughKeepsRetrying(t *testing.T) {
	var trips atomic.Int32
	transportErr := unhashableError{extra: []byte("meta"), msg: "connection reset"}
	cfg := NewConfiguration()
	cfg.HTTPClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		trips.Add(1)
		return nil, transportErr
	})}
	cfg.Retry = &RetryConfig{MaxRetries: 2, WaitMin: time.Millisecond, WaitMax: 2 * time.Millisecond}
	cfg.WithMiddleware(MiddlewareFuncs{
		ResponseFunc: func(_ *http.Request, resp *http.Response, err error) (*http.Response, error) {
			return resp, err
		},
	})
	api := NewAPIClient(cfg)
	req, err := http.NewRequest(http.MethodGet, "https://example.test/retry", nil)
	if err != nil {
		t.Fatal(err)
	}

	_, err = api.CallAPI(req)
	if err == nil || !strings.Contains(err.Error(), transportErr.msg) {
		t.Fatalf("error = %v, want the transport error", err)
	}
	if got := trips.Load(); got != 3 {
		t.Fatalf("transport calls = %d, want 3", got)
	}
}

func TestSameValue(t *testing.T) {
	shared := []byte("meta")
	body := &closeCounter{body: "x"}
	headers := map[string]int{"a": 1}
	noop := func() {}
	type code struct{ n int }
	cases := []struct {
		name string
		a, b any
		want bool
	}{
		{name: "same pointer", a: body, b: body, want: true},
		{name: "pointers to equal values", a: &closeCounter{body: "x"}, b: &closeCounter{body: "x"}, want: false},
		{name: "equal comparable values", a: code{n: 1}, b: code{n: 1}, want: true},
		{name: "different comparable values", a: code{n: 1}, b: code{n: 2}, want: false},
		{name: "same slice-holding value", a: unhashableError{extra: shared, msg: "m"}, b: unhashableError{extra: shared, msg: "m"}, want: true},
		{name: "slice-holding value with other storage", a: unhashableError{extra: shared, msg: "m"}, b: unhashableError{extra: []byte("meta"), msg: "m"}, want: false},
		{name: "same map", a: headers, b: headers, want: true},
		{name: "different maps", a: headers, b: map[string]int{"a": 1}, want: false},
		{name: "same function", a: noop, b: noop, want: true},
		{name: "wrappers around the same body", a: unhashableWrap{extra: shared, inner: body}, b: unhashableWrap{extra: shared, inner: body}, want: true},
		{name: "wrappers around different bodies", a: unhashableWrap{extra: shared, inner: body}, b: unhashableWrap{extra: shared, inner: &closeCounter{}}, want: false},
		{name: "different types", a: body, b: code{n: 1}, want: false},
		{name: "nil and value", a: nil, b: body, want: false},
		{name: "both nil", a: nil, b: nil, want: true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := sameValue(reflect.ValueOf(test.a), reflect.ValueOf(test.b)); got != test.want {
				t.Fatalf("sameValue = %v, want %v", got, test.want)
			}
		})
	}
}

// A value-type wrapper whose Unwrap returns a copy of itself must not loop.
func TestUnwrapChainStopsAtARepeatedValue(t *testing.T) {
	inner := &closeCounter{body: "x"}
	loop := selfUnwrap{extra: []byte("meta"), inner: inner}
	if bodyDependsOn(loop, &closeCounter{}) {
		t.Fatal("unrelated body reported as a dependency")
	}
	if got := len(unwrapChain(loop)); got != 1 {
		t.Fatalf("chain length = %d, want 1", got)
	}
}

type selfUnwrap struct {
	extra []byte
	inner *closeCounter
}

func (w selfUnwrap) Read(p []byte) (int, error) { return w.inner.Read(p) }

func (w selfUnwrap) Close() error { return w.inner.Close() }

func (w selfUnwrap) Unwrap() io.ReadCloser { return w }
