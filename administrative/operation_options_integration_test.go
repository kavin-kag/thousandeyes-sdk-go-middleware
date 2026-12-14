package administrative

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thousandeyes/thousandeyes-sdk-go/v4/client"
)

func TestGeneratedOperationsHonorPerCallOptionsAndMiddleware(t *testing.T) {
	const configuredToken = "configured-token"
	const callToken = "call-token"
	var mu sync.Mutex
	var order []string
	var sawXML bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/roles":
			if r.Method == http.MethodPost {
				if r.Header.Get("Content-Type") == "application/xml" {
					mu.Lock()
					sawXML = true
					mu.Unlock()
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = io.WriteString(w, `{"roleId":"35","name":"Organization Admin","isBuiltin":true}`)
				return
			}
			if got := r.Header.Get("Authorization"); got != "Bearer "+callToken {
				t.Errorf("Authorization = %q", got)
			}
			if len(r.Header.Values("Authorization")) != 1 {
				t.Errorf("Authorization values = %#v", r.Header.Values("Authorization"))
			}
			if got := r.Header.Get("X-Request-ID"); got != "role-req" {
				t.Errorf("X-Request-ID = %q", got)
			}
			if got := r.Header.Get("Accept"); got != "application/json" {
				t.Errorf("Accept = %q", got)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"roles":[{"roleId":"35","name":"Organization Admin","isBuiltin":true}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	cfg := client.NewConfiguration().WithServerUrl(server.URL).WithAuthToken(configuredToken)
	originalClient := server.Client()
	cfg.HTTPClient = originalClient
	callerTransport := originalClient.Transport
	cfg.WithMiddleware(client.MiddlewareFuncs{
		RequestFunc: func(r *http.Request) error {
			if r.Method == http.MethodGet && r.URL.Path == "/roles" {
				if got := r.Header.Get("Authorization"); got != "Bearer "+callToken {
					t.Errorf("middleware saw Authorization %q", got)
				}
				if got := r.Header.Get("X-Request-ID"); got != "role-req" {
					t.Errorf("middleware saw X-Request-ID %q", got)
				}
				if _, ok := r.Context().Deadline(); !ok {
					t.Error("middleware ran before the per-call deadline was applied")
				}
				if !strings.Contains(r.Header.Get("User-Agent"), "ThousandEyes") {
					t.Errorf("middleware saw User-Agent %q", r.Header.Get("User-Agent"))
				}
			}
			mu.Lock()
			order = append(order, "request")
			mu.Unlock()
			return nil
		},
		ResponseFunc: func(r *http.Request, resp *http.Response, err error) (*http.Response, error) {
			if resp != nil {
				if _, peekErr := client.PeekResponseBody(resp, client.DefaultPeekLimit); peekErr != nil {
					return resp, peekErr
				}
			}
			mu.Lock()
			order = append(order, "response")
			mu.Unlock()
			return resp, err
		},
	})
	api := client.NewAPIClient(cfg)
	again := client.NewAPIClient(cfg)
	if originalClient.Transport != callerTransport {
		t.Fatal("caller transport was replaced")
	}
	if again.GetConfig().HTTPClient != api.GetConfig().HTTPClient {
		t.Fatal("second client installed another HTTP client")
	}
	if cfg.AuthToken != configuredToken {
		t.Fatal("configuration token changed")
	}

	rolesAPI := (*RolesAPIService)(&api.Common)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	roles, resp, err := rolesAPI.GetRoles().
		WithContext(ctx).
		WithHeader("X-Request-ID", "role-req").
		WithHeader("x-request-id", "role-req").
		WithBearerToken(callToken).
		WithAccept("application/json").
		Execute()
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got := roles.GetRoles()[0].GetName(); got != "Organization Admin" {
		t.Fatalf("role name = %q", got)
	}
	mu.Lock()
	gotOrder := append([]string(nil), order...)
	mu.Unlock()
	if len(gotOrder) != 2 || gotOrder[0] != "request" || gotOrder[1] != "response" {
		t.Fatalf("middleware order = %v", gotOrder)
	}

	bodyJSON := []byte(`{"permissions":["56","315"],"name":"Organization Admin"}`)
	var body RoleRequestBody
	if err := json.Unmarshal(bodyJSON, &body); err != nil {
		t.Fatal(err)
	}
	created, resp, err := rolesAPI.CreateRole().RoleRequestBody(body).WithContentType("application/json; charset=utf-8").Execute()
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if created.GetName() != "Organization Admin" {
		t.Fatalf("created name = %q", created.GetName())
	}

	var blocked int32
	blockedServer := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		atomic.AddInt32(&blocked, 1)
	}))
	t.Cleanup(blockedServer.Close)
	blockedCfg := client.NewConfiguration().WithServerUrl(blockedServer.URL).WithAuthToken(configuredToken)
	blockedCfg.HTTPClient = blockedServer.Client()
	blockedAPI := client.NewAPIClient(blockedCfg)
	blockedRoles := (*RolesAPIService)(&blockedAPI.Common)
	_, _, err = blockedRoles.CreateRole().RoleRequestBody(body).WithContentType("application/xml").Execute()
	if err == nil {
		t.Fatal("expected content type error")
	}
	_, _, err = blockedRoles.GetRoles().WithBearerToken(callToken).WithHeader("Authorization", "Bearer other").Execute()
	if !errors.Is(err, client.ErrAuthConflict) {
		t.Fatalf("conflict error = %v", err)
	}
	if atomic.LoadInt32(&blocked) != 0 {
		t.Fatal("invalid call reached HTTP")
	}

	// Middleware may change Content-Type after validation. Use a dedicated server.
	var xmlHits int32
	xmlServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") == "application/xml" {
			atomic.AddInt32(&xmlHits, 1)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"roleId":"35","name":"Organization Admin","isBuiltin":true}`)
	}))
	t.Cleanup(xmlServer.Close)
	xmlCfg := client.NewConfiguration().WithServerUrl(xmlServer.URL).WithAuthToken(configuredToken)
	xmlCfg.HTTPClient = xmlServer.Client()
	xmlCfg.WithMiddleware(client.MiddlewareFuncs{RequestFunc: func(r *http.Request) error {
		r.Header.Set("Content-Type", "application/xml")
		return nil
	}})
	xmlAPI := client.NewAPIClient(xmlCfg)
	xmlRoles := (*RolesAPIService)(&xmlAPI.Common)
	if _, _, err := xmlRoles.CreateRole().RoleRequestBody(body).WithContentType("application/json").Execute(); err != nil {
		t.Fatal(err)
	}
	if atomic.LoadInt32(&xmlHits) != 1 {
		t.Fatal("middleware Content-Type was revalidated and dropped")
	}

	_ = again
	_ = sawXML
}

func TestGeneratedPaginationKeepsPerCallOptions(t *testing.T) {
	const token = "page-token"
	var mu sync.Mutex
	seenAuth := map[string]string{}
	seenHeader := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenAuth[r.URL.Query().Get("cursor")] = r.Header.Get("Authorization")
		seenHeader[r.URL.Query().Get("cursor")] = r.Header.Get("X-Request-ID")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("cursor") == "" {
			_, _ = io.WriteString(w, `{"auditEvents":[{"event":"first"}],"_links":{"next":{"href":"`+serverURLPlaceholder(r)+`/audit-user-events?cursor=page-2"}}}`)
			return
		}
		_, _ = io.WriteString(w, `{"auditEvents":[{"event":"second"}]}`)
	}))
	t.Cleanup(server.Close)

	cfg := client.NewConfiguration().WithServerUrl(server.URL).WithAuthToken("configured")
	cfg.HTTPClient = server.Client()
	api := client.NewAPIClient(cfg)
	eventsAPI := (*UserEventsAPIService)(&api.Common)
	request := eventsAPI.GetUserEvents().WithHeader("X-Request-ID", "page").WithBearerToken(token)
	pager := request.Paginated()
	ctx := context.Background()
	first, _, err := pager.NextPage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := pager.NextPage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if first.GetAuditEvents()[0].GetEvent() != "first" || second.GetAuditEvents()[0].GetEvent() != "second" {
		t.Fatalf("pages = %#v %#v", first.GetAuditEvents(), second.GetAuditEvents())
	}
	mu.Lock()
	defer mu.Unlock()
	for cursor, auth := range seenAuth {
		if auth != "Bearer "+token {
			t.Errorf("cursor %q auth = %q", cursor, auth)
		}
		if seenHeader[cursor] != "page" {
			t.Errorf("cursor %q header = %q", cursor, seenHeader[cursor])
		}
	}
	if cfg.AuthToken != "configured" {
		t.Fatal("pagination mutated configuration")
	}
}

func serverURLPlaceholder(r *http.Request) string {
	return "http://" + r.Host
}

func TestGeneratedPaginationCancellation(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"auditEvents":[{"event":"first"}],"_links":{"next":{"href":"http://`+r.Host+`/audit-user-events?cursor=page-2"}}}`)
	}))
	t.Cleanup(server.Close)
	cfg := client.NewConfiguration().WithServerUrl(server.URL)
	cfg.HTTPClient = server.Client()
	api := client.NewAPIClient(cfg)
	eventsAPI := (*UserEventsAPIService)(&api.Common)
	ctx, cancel := context.WithCancel(context.Background())
	pager := eventsAPI.GetUserEvents().WithHeader("X-Request-ID", "cancel").Paginated()
	if _, _, err := pager.NextPage(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	_, _, err := pager.NextPage(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("second page error = %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d, want 1", hits.Load())
	}
}

func TestGeneratedConcurrentCallsDoNotLeak(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		auth := r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"roles":[{"roleId":"1","name":"`+id+"|"+auth+`","isBuiltin":true}]}`)
	}))
	t.Cleanup(server.Close)
	cfg := client.NewConfiguration().WithServerUrl(server.URL).WithAuthToken("configured")
	cfg.HTTPClient = server.Client()
	api := client.NewAPIClient(cfg)
	rolesAPI := (*RolesAPIService)(&api.Common)
	var wg sync.WaitGroup
	for _, id := range []string{"alpha", "beta"} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			roles, resp, err := rolesAPI.GetRoles().WithHeader("X-Request-ID", id).WithBearerToken("token-" + id).Execute()
			if err != nil {
				t.Error(err)
				return
			}
			resp.Body.Close()
			want := id + "|Bearer token-" + id
			if got := roles.GetRoles()[0].GetName(); got != want {
				t.Errorf("name = %q, want %q", got, want)
			}
		}(id)
	}
	wg.Wait()
}

type countingTransport struct {
	base  http.RoundTripper
	trips *atomic.Int32
}

func (c countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	c.trips.Add(1)
	return c.base.RoundTrip(req)
}

func TestGeneratedOperationCombinesOptionsTransportRetryAndMiddleware(t *testing.T) {
	const callToken = "combined-call-token"
	var hits atomic.Int32
	var trips atomic.Int32
	var mu sync.Mutex
	var attemptHeaders []int
	var auths []string
	var requestIDs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		mu.Lock()
		attemptHeaders = append(attemptHeaders, len(r.Header.Values("X-Attempt")))
		auths = append(auths, r.Header.Get("Authorization"))
		requestIDs = append(requestIDs, r.Header.Get("X-Request-ID"))
		mu.Unlock()
		if n == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"title":"slow down"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"roles":[{"roleId":"35","name":"Organization Admin","isBuiltin":true}]}`)
	}))
	t.Cleanup(server.Close)

	base := server.Client()
	callerTransport := base.Transport
	base.Transport = countingTransport{base: callerTransport, trips: &trips}
	cfg := client.NewConfiguration().
		WithServerUrl(server.URL).
		WithAuthToken("configured-token").
		WithRetry(client.RetryConfig{
			MaxRetries: 1,
			WaitMin:    time.Millisecond,
			WaitMax:    time.Millisecond,
		})
	cfg.HTTPClient = base
	var middlewareCalls atomic.Int32
	cfg.WithMiddleware(client.MiddlewareFuncs{
		RequestFunc: func(r *http.Request) error {
			middlewareCalls.Add(1)
			r.Header.Add("X-Attempt", "once")
			return nil
		},
		ResponseFunc: func(r *http.Request, resp *http.Response, err error) (*http.Response, error) {
			if resp != nil {
				if _, peekErr := client.PeekResponseBody(resp, client.DefaultPeekLimit); peekErr != nil {
					return resp, peekErr
				}
			}
			return resp, err
		},
	})
	api := client.NewAPIClient(cfg)
	if base.Transport == nil {
		t.Fatal("caller transport was cleared")
	}
	if _, replaced := base.Transport.(countingTransport); !replaced {
		t.Fatal("caller transport was replaced")
	}
	rolesAPI := (*RolesAPIService)(&api.Common)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	roles, resp, err := rolesAPI.GetRoles().
		WithContext(ctx).
		WithHeader("X-Request-ID", "combined-req").
		WithBearerToken(callToken).
		Execute()
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got := roles.GetRoles()[0].GetName(); got != "Organization Admin" {
		t.Fatalf("role name = %q", got)
	}
	if hits.Load() != 2 || trips.Load() != 2 || middlewareCalls.Load() != 2 {
		t.Fatalf("server hits %d, transport trips %d, middleware %d; want 2 each", hits.Load(), trips.Load(), middlewareCalls.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(attemptHeaders) != 2 || attemptHeaders[0] != 1 || attemptHeaders[1] != 1 {
		t.Fatalf("X-Attempt counts = %v, want [1 1]", attemptHeaders)
	}
	for i, auth := range auths {
		if auth != "Bearer "+callToken {
			t.Fatalf("attempt %d Authorization = %q", i, auth)
		}
		if requestIDs[i] != "combined-req" {
			t.Fatalf("attempt %d X-Request-ID = %q", i, requestIDs[i])
		}
	}
}

func TestGeneratedExecuteContextCancelsBeforeSend(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits.Add(1)
	}))
	t.Cleanup(server.Close)
	cfg := client.NewConfiguration().WithServerUrl(server.URL).WithAuthToken("configured")
	cfg.HTTPClient = server.Client()
	api := client.NewAPIClient(cfg)
	rolesAPI := (*RolesAPIService)(&api.Common)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, resp, err := rolesAPI.GetRoles().ExecuteContext(ctx)
	if resp != nil {
		resp.Body.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want canceled", err)
	}
	if hits.Load() != 0 {
		t.Fatal("canceled ExecuteContext reached HTTP")
	}
}

func TestGeneratedGetRolesRejectsUndeclaredContentType(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits.Add(1)
	}))
	t.Cleanup(server.Close)
	cfg := client.NewConfiguration().WithServerUrl(server.URL)
	cfg.HTTPClient = server.Client()
	api := client.NewAPIClient(cfg)
	rolesAPI := (*RolesAPIService)(&api.Common)
	_, _, err := rolesAPI.GetRoles().WithContentType("application/json").Execute()
	if err == nil {
		t.Fatal("expected content type error")
	}
	if hits.Load() != 0 {
		t.Fatal("rejected content type reached HTTP")
	}
}

func TestGeneratedAllKeepsPerCallOptions(t *testing.T) {
	const token = "all-token"
	var mu sync.Mutex
	seen := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.URL.Query().Get("cursor")] = r.Header.Get("Authorization") + "|" + r.Header.Get("X-Request-ID")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("cursor") == "" {
			_, _ = io.WriteString(w, `{"auditEvents":[{"event":"first"}],"_links":{"next":{"href":"http://`+r.Host+`/audit-user-events?cursor=page-2"}}}`)
			return
		}
		_, _ = io.WriteString(w, `{"auditEvents":[{"event":"second"}]}`)
	}))
	t.Cleanup(server.Close)
	cfg := client.NewConfiguration().WithServerUrl(server.URL).WithAuthToken("configured")
	cfg.HTTPClient = server.Client()
	api := client.NewAPIClient(cfg)
	eventsAPI := (*UserEventsAPIService)(&api.Common)
	var events []string
	for event, err := range eventsAPI.GetUserEvents().WithHeader("X-Request-ID", "all").WithBearerToken(token).All(context.Background()) {
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, event.GetEvent())
	}
	if len(events) != 2 || events[0] != "first" || events[1] != "second" {
		t.Fatalf("events = %#v", events)
	}
	mu.Lock()
	defer mu.Unlock()
	for cursor, got := range seen {
		if got != "Bearer "+token+"|all" {
			t.Errorf("cursor %q = %q", cursor, got)
		}
	}
}

func TestGeneratedOperationCancelsDuringRetryWait(t *testing.T) {
	var hits atomic.Int32
	started := make(chan struct{})
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		once.Do(func() { close(started) })
		w.Header().Set("Retry-After", "30")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"title":"slow down"}`)
	}))
	t.Cleanup(server.Close)
	cfg := client.NewConfiguration().WithServerUrl(server.URL).WithAuthToken("configured")
	cfg.HTTPClient = server.Client()
	api := client.NewAPIClient(cfg)
	rolesAPI := (*RolesAPIService)(&api.Common)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, resp, err := rolesAPI.GetRoles().WithContext(ctx).WithBearerToken("wait-token").Execute()
		if resp != nil {
			resp.Body.Close()
		}
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("retry wait did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation during retry wait did not return")
	}
	if hits.Load() != 1 {
		t.Fatalf("attempts = %d, want 1", hits.Load())
	}
}

func TestGeneratedCreateRoleRetriesReplayBodyAndOrder(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	var order []string
	var attemptHeaders []int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(body))
		attemptHeaders = append(attemptHeaders, len(r.Header.Values("X-Attempt")))
		n := len(bodies)
		mu.Unlock()
		if n == 1 {
			w.Header().Set("Retry-After", "0")
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"title":"slow down"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"roleId":"35","name":"Organization Admin","isBuiltin":true}`)
	}))
	t.Cleanup(server.Close)
	cfg := client.NewConfiguration().WithServerUrl(server.URL).WithAuthToken("configured-token").WithRetry(client.RetryConfig{
		MaxRetries: 1,
		WaitMin:    time.Millisecond,
		WaitMax:    time.Millisecond,
	})
	cfg.HTTPClient = server.Client()
	cfg.WithMiddleware(client.MiddlewareFuncs{
		RequestFunc: func(r *http.Request) error {
			if r.Header.Get("Authorization") != "Bearer configured-token" {
				t.Errorf("Authorization = %q", r.Header.Get("Authorization"))
			}
			r.Header.Add("X-Attempt", "once")
			mu.Lock()
			order = append(order, "request")
			mu.Unlock()
			return nil
		},
		ResponseFunc: func(_ *http.Request, resp *http.Response, err error) (*http.Response, error) {
			if resp != nil {
				if _, peekErr := client.PeekResponseBody(resp, client.DefaultPeekLimit); peekErr != nil {
					return resp, peekErr
				}
			}
			mu.Lock()
			order = append(order, "response")
			mu.Unlock()
			return resp, err
		},
	})
	api := client.NewAPIClient(cfg)
	rolesAPI := (*RolesAPIService)(&api.Common)
	var body RoleRequestBody
	if err := json.Unmarshal([]byte(`{"permissions":["56","315"],"name":"Organization Admin"}`), &body); err != nil {
		t.Fatal(err)
	}
	created, resp, err := rolesAPI.CreateRole().RoleRequestBody(body).Execute()
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if created.GetName() != "Organization Admin" {
		t.Fatalf("name = %q", created.GetName())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 || bodies[0] == "" || bodies[0] != bodies[1] {
		t.Fatalf("bodies = %#v", bodies)
	}
	if len(order) != 4 || order[0] != "request" || order[1] != "response" || order[2] != "request" || order[3] != "response" {
		t.Fatalf("order = %v", order)
	}
	if len(attemptHeaders) != 2 || attemptHeaders[0] != 1 || attemptHeaders[1] != 1 {
		t.Fatalf("X-Attempt counts = %v", attemptHeaders)
	}
}
