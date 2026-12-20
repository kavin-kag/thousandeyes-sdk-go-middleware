package client_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thousandeyes/thousandeyes-sdk-go/v5/client"
	"github.com/thousandeyes/thousandeyes-sdk-go/v5/usage"
)

// CP-4979 regression tests. Each test runs the generated
// GetEnterpriseAgentsUnitsUsage operation through the public API with CP-4716
// per-call options, a caller-owned CP-4717 transport, CP-4718 retry settings
// and CP-4719 middleware at the same time. SDK regeneration rewrites only the
// API package directories, so these tests stay in the client package.

const (
	configuredToken = "configured-token"
	callToken       = "call-token"
	requestID       = "usage-req"
	defaultAccept   = "application/hal+json,application/json,application/problem+json"
)

func enterpriseAgentsPage(nextCursor, aid, name string) string {
	next := ""
	if nextCursor != "" {
		next = `,"_links":{"next":{"href":"https://api.thousandeyes.com/v7/usage/units/enterprise-agents?cursor=` + nextCursor + `"}}`
	}
	return `{"breakdowns":[{"aid":"` + aid + `","accountGroupName":"` + name + `"}]` + next + `}`
}

// callerTransport is the caller's own transport. The SDK must send every
// attempt through it and must not change its settings.
type callerTransport struct {
	base  *http.Transport
	trips atomic.Int32
}

func (t *callerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.trips.Add(1)
	return t.base.RoundTrip(r)
}

// seenAttempt is one HTTP attempt as the server or a request hook saw it.
type seenAttempt struct {
	requestID string
	auth      string
	accept    string
	cursor    string
	marks     int
}

// cp4979Reply answers attempt n, counted from 1, of one call and cursor.
type cp4979Reply func(n int, seen seenAttempt, w http.ResponseWriter)

type cp4979Harness struct {
	t          *testing.T
	httpClient *http.Client
	transport  *callerTransport
	cfg        *client.Configuration
	usage      *usage.UsageAPIService
	// responses receives the status of each attempt once the response hooks ran.
	responses chan int

	mu       sync.Mutex
	counts   map[string]int
	served   []seenAttempt
	hooked   []seenAttempt
	statuses []int
}

func newCP4979Harness(t *testing.T, reply cp4979Reply) *cp4979Harness {
	t.Helper()
	h := &cp4979Harness{t: t, counts: map[string]int{}, responses: make(chan int, 32)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/usage/units/enterprise-agents" {
			t.Errorf("path = %q", r.URL.Path)
		}
		seen := seenAttempt{
			requestID: r.Header.Get("X-Request-ID"),
			auth:      r.Header.Get("Authorization"),
			accept:    r.Header.Get("Accept"),
			cursor:    r.URL.Query().Get("cursor"),
			marks:     len(r.Header.Values("X-Attempt-Mark")),
		}
		h.mu.Lock()
		key := seen.requestID + "|" + seen.cursor
		h.counts[key]++
		n := h.counts[key]
		h.served = append(h.served, seen)
		h.mu.Unlock()
		reply(n, seen, w)
	}))
	t.Cleanup(server.Close)

	base := http.DefaultTransport.(*http.Transport).Clone()
	base.ResponseHeaderTimeout = 5 * time.Second
	base.IdleConnTimeout = 45 * time.Second
	base.MaxIdleConnsPerHost = 4
	t.Cleanup(base.CloseIdleConnections)
	h.transport = &callerTransport{base: base}
	h.httpClient = &http.Client{Transport: h.transport, Timeout: 10 * time.Second}

	h.cfg = client.NewConfiguration().
		WithServerUrl(server.URL).
		WithAuthToken(configuredToken).
		WithRetry(client.RetryConfig{MaxRetries: 2, WaitMin: time.Millisecond, WaitMax: 5 * time.Millisecond})
	h.cfg.HTTPClient = h.httpClient
	api := client.NewAPIClient(h.cfg)
	api.Use(client.MiddlewareFuncs{
		RequestFunc: func(r *http.Request) error {
			h.mu.Lock()
			h.hooked = append(h.hooked, seenAttempt{requestID: r.Header.Get("X-Request-ID"), auth: r.Header.Get("Authorization")})
			h.mu.Unlock()
			// Add, not Set: a mark carried over from an earlier attempt
			// would reach the server twice.
			r.Header.Add("X-Attempt-Mark", "1")
			return nil
		},
		ResponseFunc: func(_ *http.Request, resp *http.Response, err error) (*http.Response, error) {
			if resp == nil {
				return resp, err
			}
			if _, peekErr := client.PeekResponseBody(resp, client.DefaultPeekLimit); peekErr != nil {
				return resp, peekErr
			}
			h.mu.Lock()
			h.statuses = append(h.statuses, resp.StatusCode)
			h.mu.Unlock()
			select {
			case h.responses <- resp.StatusCode:
			default:
			}
			return resp, err
		},
	})
	h.usage = (*usage.UsageAPIService)(&api.Common)
	return h
}

func (h *cp4979Harness) snapshot() (served, hooked []seenAttempt, statuses []int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]seenAttempt(nil), h.served...), append([]seenAttempt(nil), h.hooked...), append([]int(nil), h.statuses...)
}

// assertCallerClientUntouched checks that every attempt went through the
// caller's transport and that the SDK changed none of the caller's settings.
func (h *cp4979Harness) assertCallerClientUntouched() {
	h.t.Helper()
	served, _, _ := h.snapshot()
	if got := int(h.transport.trips.Load()); got != len(served) {
		h.t.Errorf("caller transport round trips = %d, server attempts = %d, want them equal", got, len(served))
	}
	h.assertCallerSettingsUnchanged()
}

func (h *cp4979Harness) assertCallerSettingsUnchanged() {
	h.t.Helper()
	base := h.transport.base
	if h.httpClient.Transport != h.transport || h.httpClient.Timeout != 10*time.Second ||
		base.ResponseHeaderTimeout != 5*time.Second || base.IdleConnTimeout != 45*time.Second ||
		base.MaxIdleConnsPerHost != 4 {
		h.t.Error("the SDK changed the caller's HTTP client or transport")
	}
	if h.cfg.AuthToken != configuredToken {
		h.t.Errorf("configured token = %q, want %q", h.cfg.AuthToken, configuredToken)
	}
}

// assertEveryAttemptUsedTheCallOptions checks the request hook and the server
// saw this call's options on every attempt, with exactly one hook mark.
func (h *cp4979Harness) assertEveryAttemptUsedTheCallOptions(wantAccept string) {
	h.t.Helper()
	served, hooked, _ := h.snapshot()
	for i, seen := range served {
		if seen.requestID != requestID || seen.auth != "Bearer "+callToken || seen.accept != wantAccept || seen.marks != 1 {
			h.t.Errorf("server attempt %d = %+v, want X-Request-ID %q, the call token, Accept %q and one mark",
				i+1, seen, requestID, wantAccept)
		}
	}
	if len(hooked) != len(served) {
		h.t.Errorf("request hooks = %d, server attempts = %d, want one hook run per attempt", len(hooked), len(served))
	}
	for i, seen := range hooked {
		if seen.requestID != requestID || seen.auth != "Bearer "+callToken {
			h.t.Errorf("request hook %d saw %+v, want the per-call header and token", i+1, seen)
		}
	}
}

func unavailableOnFirstAttempt(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "0")
	w.WriteHeader(http.StatusServiceUnavailable)
}

func TestCP4979RetryUsesPerCallOptionsOnEveryAttempt(t *testing.T) {
	h := newCP4979Harness(t, func(n int, _ seenAttempt, w http.ResponseWriter) {
		if n == 1 {
			unavailableOnFirstAttempt(w)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, enterpriseAgentsPage("", "1", "page-1"))
	})
	const accept = "application/hal+json, application/json;q=0.9"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	page, resp, err := h.usage.GetEnterpriseAgentsUnitsUsage().
		Options(client.CallOptions{}.
			WithHeader("X-Request-ID", requestID).
			WithBearerToken(callToken).
			WithAccept(accept)).
		ExecuteContext(ctx)
	if err != nil {
		t.Fatalf("ExecuteContext() error = %v", err)
	}
	if resp == nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("response = %v, want 200", resp)
	}
	if got := page.GetBreakdowns()[0].GetAccountGroupName(); got != "page-1" {
		t.Fatalf("account group = %q, want page-1 decoded after the hook peeked at the body", got)
	}
	served, _, statuses := h.snapshot()
	if len(served) != 2 {
		t.Fatalf("server attempts = %d, want 2 (one SDK retry)", len(served))
	}
	if fmt.Sprint(statuses) != fmt.Sprint([]int{http.StatusServiceUnavailable, http.StatusOK}) {
		t.Fatalf("response hook statuses = %v, want [503 200]", statuses)
	}
	h.assertEveryAttemptUsedTheCallOptions(accept)
	h.assertCallerClientUntouched()
}

// pagesWithRetry serves two pages and fails the first attempt for page 2.
func pagesWithRetry(n int, seen seenAttempt, w http.ResponseWriter) {
	if seen.cursor == "page-2" && n == 1 {
		unavailableOnFirstAttempt(w)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if seen.cursor == "" {
		_, _ = io.WriteString(w, enterpriseAgentsPage("page-2", "1", "page-1"))
		return
	}
	_, _ = io.WriteString(w, enterpriseAgentsPage("", "2", "page-2"))
}

func (h *cp4979Harness) assertPagesAndRetry() {
	h.t.Helper()
	served, _, _ := h.snapshot()
	var cursors []string
	for _, seen := range served {
		cursors = append(cursors, seen.cursor)
	}
	if fmt.Sprintf("%q", cursors) != fmt.Sprintf("%q", []string{"", "page-2", "page-2"}) {
		h.t.Fatalf("cursors = %q, want page 1, then page 2 twice (one SDK retry)", cursors)
	}
	h.assertEveryAttemptUsedTheCallOptions(defaultAccept)
	h.assertCallerClientUntouched()
}

func TestCP4979PaginatedKeepsOptionsOnEveryPageAndRetry(t *testing.T) {
	h := newCP4979Harness(t, pagesWithRetry)
	pager := h.usage.GetEnterpriseAgentsUnitsUsage().
		WithHeader("X-Request-ID", requestID).
		WithBearerToken(callToken).
		Paginated()

	page1, _, err := pager.NextPage(context.Background())
	if err != nil {
		t.Fatalf("NextPage() page 1 error = %v", err)
	}
	page2, _, err := pager.NextPage(context.Background())
	if err != nil {
		t.Fatalf("NextPage() page 2 error = %v", err)
	}
	if page1.GetBreakdowns()[0].GetAccountGroupName() != "page-1" || page2.GetBreakdowns()[0].GetAccountGroupName() != "page-2" {
		t.Fatalf("pages = %+v, %+v", page1, page2)
	}
	if _, _, err := pager.NextPage(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("NextPage() after the last page error = %v, want io.EOF", err)
	}
	h.assertPagesAndRetry()
}

func TestCP4979AllKeepsOptionsOnEveryPageAndRetry(t *testing.T) {
	h := newCP4979Harness(t, pagesWithRetry)
	var names []string
	for item, err := range h.usage.GetEnterpriseAgentsUnitsUsage().
		WithHeader("X-Request-ID", requestID).
		WithBearerToken(callToken).
		All(context.Background()) {
		if err != nil {
			t.Fatalf("All() error = %v", err)
		}
		names = append(names, item.GetAccountGroupName())
	}
	if fmt.Sprintf("%q", names) != fmt.Sprintf("%q", []string{"page-1", "page-2"}) {
		t.Fatalf("All() names = %q, want page-1 and page-2", names)
	}
	h.assertPagesAndRetry()
}

func TestCP4979CancellationStopsTheCall(t *testing.T) {
	t.Run("before the first attempt", func(t *testing.T) {
		h := newCP4979Harness(t, func(int, seenAttempt, http.ResponseWriter) {
			t.Error("a canceled call reached the server")
		})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, resp, err := h.usage.GetEnterpriseAgentsUnitsUsage().
			WithHeader("X-Request-ID", requestID).
			WithBearerToken(callToken).
			ExecuteContext(ctx)
		if !errors.Is(err, context.Canceled) || resp != nil {
			t.Fatalf("ExecuteContext() = %v, %v, want no response and context.Canceled", resp, err)
		}
		// As with a plain http.Client, the caller's transport may receive the
		// canceled request, but it must return without contacting the server.
		if served, _, _ := h.snapshot(); len(served) != 0 {
			t.Fatalf("server attempts = %d, want 0", len(served))
		}
		h.assertCallerSettingsUnchanged()
	})

	t.Run("during a server-directed retry wait", func(t *testing.T) {
		h := newCP4979Harness(t, func(_ int, _ seenAttempt, w http.ResponseWriter) {
			// Far above WaitMax: a server-directed wait is not capped, so
			// only the canceled context can end it.
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(http.StatusTooManyRequests)
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, _, err := h.usage.GetEnterpriseAgentsUnitsUsage().
				WithHeader("X-Request-ID", requestID).
				WithBearerToken(callToken).
				ExecuteContext(ctx)
			done <- err
		}()
		select {
		case <-h.responses:
		case <-time.After(5 * time.Second):
			t.Fatal("the first attempt did not finish")
		}
		cancel()
		var err error
		select {
		case err = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("canceling the context did not end the 30s retry wait")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ExecuteContext() error = %v, want context.Canceled", err)
		}
		served, hooked, _ := h.snapshot()
		if len(served) != 1 || len(hooked) != 1 {
			t.Fatalf("server attempts = %d, request hooks = %d, want 1 and 1", len(served), len(hooked))
		}
		h.assertEveryAttemptUsedTheCallOptions(defaultAccept)
		h.assertCallerClientUntouched()
	})
}

func TestCP4979ConcurrentCallsStayIndependent(t *testing.T) {
	const calls = 4
	arrived := make(chan struct{})
	var firstAttempts atomic.Int32
	h := newCP4979Harness(t, func(n int, seen seenAttempt, w http.ResponseWriter) {
		if n == 1 {
			// Hold every first attempt until all calls are in flight.
			if firstAttempts.Add(1) == calls {
				close(arrived)
			}
			select {
			case <-arrived:
			case <-time.After(5 * time.Second):
				t.Error("the calls did not run at the same time")
			}
			unavailableOnFirstAttempt(w)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, enterpriseAgentsPage("", "1", seen.requestID))
	})

	tokens := make(map[string]string, calls)
	var wg sync.WaitGroup
	for i := 0; i < calls; i++ {
		id, token := fmt.Sprintf("call-%d", i), fmt.Sprintf("token-%d", i)
		tokens[id] = "Bearer " + token
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			page, _, err := h.usage.GetEnterpriseAgentsUnitsUsage().
				WithHeader("X-Request-ID", id).
				WithBearerToken(token).
				ExecuteContext(ctx)
			if err != nil {
				t.Errorf("%s: ExecuteContext() error = %v", id, err)
				return
			}
			if got := page.GetBreakdowns()[0].GetAccountGroupName(); got != id {
				t.Errorf("%s: received the page for %q", id, got)
			}
		}()
	}
	wg.Wait()

	served, hooked, statuses := h.snapshot()
	perCall := make(map[string]int, calls)
	for _, seen := range served {
		perCall[seen.requestID]++
		if seen.auth != tokens[seen.requestID] || seen.accept != defaultAccept || seen.marks != 1 {
			t.Errorf("server attempt %+v, want Authorization %q, the generated Accept and one mark",
				seen, tokens[seen.requestID])
		}
	}
	for id := range tokens {
		if perCall[id] != 2 {
			t.Errorf("%s: server attempts = %d, want 2 (one SDK retry)", id, perCall[id])
		}
	}
	for _, seen := range hooked {
		if seen.auth != tokens[seen.requestID] {
			t.Errorf("request hook saw %+v, want the token of that call", seen)
		}
	}
	if len(hooked) != 2*calls || len(statuses) != 2*calls {
		t.Errorf("request hooks = %d, response hooks = %d, want %d each", len(hooked), len(statuses), 2*calls)
	}
	h.assertCallerClientUntouched()
}
