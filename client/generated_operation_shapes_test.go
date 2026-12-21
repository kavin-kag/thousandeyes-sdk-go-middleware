package client_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/thousandeyes/thousandeyes-sdk-go/v5/administrative"
	"github.com/thousandeyes/thousandeyes-sdk-go/v5/client"
)

// These tests run one generated operation of each shape through the public
// API: one that returns a value, one that returns only *http.Response, one
// that sends a JSON request body, and one that is paginated.

type shapeRequest struct {
	method string
	path   string
	cursor string
	header http.Header
	body   string
}

// shapeServer answers the administrative operations used below and records
// every request it receives.
type shapeServer struct {
	*httptest.Server
	mu       sync.Mutex
	requests []shapeRequest
}

func newShapeServer(t *testing.T) *shapeServer {
	t.Helper()
	s := &shapeServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen := shapeRequest{
			method: r.Method,
			path:   r.URL.Path,
			cursor: r.URL.Query().Get("cursor"),
			header: r.Header.Clone(),
			body:   string(body),
		}
		s.mu.Lock()
		s.requests = append(s.requests, seen)
		s.mu.Unlock()

		w.Header().Set("X-Echo-Call", r.Header.Get("X-Call-ID"))
		w.Header().Set("X-Echo-Authorization", strings.Join(r.Header.Values("Authorization"), "|"))
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/account-groups":
			_, _ = io.WriteString(w, `{"accountGroups":[{"aid":"1","accountGroupName":"first"}]}`)
		case r.Method == http.MethodPost && r.URL.Path == "/account-groups":
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"aid":"2","accountGroupName":"created"}`)
		case r.Method == http.MethodDelete && r.URL.Path == "/account-groups/ag-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/audit-user-events" && seen.cursor == "":
			_, _ = io.WriteString(w, `{"auditEvents":[{"event":"first"}],"_links":{"next":{"href":"https://api.thousandeyes.com/v7/audit-user-events?cursor=page-2"}}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/audit-user-events" && seen.cursor == "page-2":
			_, _ = io.WriteString(w, `{"auditEvents":[{"event":"second"}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

// take returns the requests received since the last call and forgets them.
func (s *shapeServer) take() []shapeRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	taken := s.requests
	s.requests = nil
	return taken
}

func (s *shapeServer) apiClient() *client.APIClient {
	cfg := client.NewConfiguration().
		WithServerUrl(s.URL).
		WithAuthToken(configuredToken).
		WithRetry(client.RetryConfig{Disabled: true})
	cfg.HTTPClient = s.Client()
	return client.NewAPIClient(cfg)
}

type sentWant struct {
	requestID string
	auth      string
	accept    string
}

func assertSent(t *testing.T, requests []shapeRequest, count int, want sentWant) {
	t.Helper()
	if len(requests) != count {
		t.Fatalf("server received %d request(s), want %d", len(requests), count)
	}
	for i, got := range requests {
		if value := got.header.Get("X-Request-ID"); value != want.requestID {
			t.Errorf("request %d X-Request-ID = %q, want %q", i, value, want.requestID)
		}
		if values := got.header.Values("Authorization"); len(values) != 1 || values[0] != want.auth {
			t.Errorf("request %d Authorization = %q, want one %q", i, values, want.auth)
		}
		if value := got.header.Get("Accept"); value != want.accept {
			t.Errorf("request %d Accept = %q, want %q", i, value, want.accept)
		}
	}
}

func TestGeneratedOperationShapesApplyPerCallOptions(t *testing.T) {
	server := newShapeServer(t)
	api := server.apiClient()
	accountGroups := (*administrative.AccountGroupsAPIService)(&api.Common)
	userEvents := (*administrative.UserEventsAPIService)(&api.Common)
	ctx := context.Background()
	perCall := sentWant{requestID: "shape-req", auth: "Bearer " + callToken, accept: "application/json"}
	defaults := sentWant{auth: "Bearer " + configuredToken, accept: defaultAccept}

	t.Run("returns a value", func(t *testing.T) {
		groups, resp, err := accountGroups.GetAccountGroups().
			WithHeader("X-Request-ID", "shape-req").
			WithBearerToken(callToken).
			WithAccept("application/json").
			ExecuteContext(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK || len(groups.GetAccountGroups()) != 1 {
			t.Fatalf("response = %d %+v", resp.StatusCode, groups)
		}
		assertSent(t, server.take(), 1, perCall)

		if _, _, err := accountGroups.GetAccountGroups().Execute(); err != nil {
			t.Fatal(err)
		}
		assertSent(t, server.take(), 1, defaults)
	})

	t.Run("returns only the response", func(t *testing.T) {
		resp, err := accountGroups.DeleteAccountGroup("ag-1").
			WithHeader("X-Request-ID", "shape-req").
			WithBearerToken(callToken).
			WithAccept("application/json").
			ExecuteContext(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("status = %d, want 204", resp.StatusCode)
		}
		requests := server.take()
		assertSent(t, requests, 1, perCall)
		if requests[0].method != http.MethodDelete || requests[0].path != "/account-groups/ag-1" {
			t.Fatalf("request = %s %s", requests[0].method, requests[0].path)
		}

		if _, err := accountGroups.DeleteAccountGroup("ag-1").Execute(); err != nil {
			t.Fatal(err)
		}
		assertSent(t, server.take(), 1, sentWant{auth: "Bearer " + configuredToken, accept: "application/json,application/problem+json"})
	})

	t.Run("sends a request body", func(t *testing.T) {
		created, _, err := accountGroups.CreateAccountGroup().
			AccountGroupRequest(*administrative.NewAccountGroupRequest("created")).
			WithHeader("X-Request-ID", "shape-req").
			WithBearerToken(callToken).
			WithContentType("application/json; charset=utf-8").
			WithAccept("application/json").
			ExecuteContext(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if created.GetAid() != "2" {
			t.Fatalf("created = %+v", created)
		}
		requests := server.take()
		assertSent(t, requests, 1, perCall)
		if got := requests[0].header.Get("Content-Type"); got != "application/json; charset=utf-8" {
			t.Fatalf("Content-Type = %q", got)
		}
		if !strings.Contains(requests[0].body, `"accountGroupName":"created"`) {
			t.Fatalf("body = %q", requests[0].body)
		}

		if _, _, err := accountGroups.CreateAccountGroup().
			AccountGroupRequest(*administrative.NewAccountGroupRequest("created")).
			Execute(); err != nil {
			t.Fatal(err)
		}
		requests = server.take()
		assertSent(t, requests, 1, defaults)
		if got := requests[0].header.Get("Content-Type"); got != "application/json" {
			t.Fatalf("default Content-Type = %q", got)
		}
	})

	t.Run("paginates", func(t *testing.T) {
		request := userEvents.GetUserEvents().
			WithHeader("X-Request-ID", "shape-req").
			WithBearerToken(callToken).
			WithAccept("application/json")
		var events []string
		for event, err := range request.All(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			events = append(events, event.GetEvent())
		}
		if got := strings.Join(events, ","); got != "first,second" {
			t.Fatalf("events = %q", got)
		}
		requests := server.take()
		assertSent(t, requests, 2, perCall)
		if requests[0].cursor != "" || requests[1].cursor != "page-2" {
			t.Fatalf("cursors = %q, %q", requests[0].cursor, requests[1].cursor)
		}

		page, _, err := userEvents.GetUserEvents().Paginated().NextPage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.GetAuditEvents()) != 1 {
			t.Fatalf("page = %+v", page)
		}
		assertSent(t, server.take(), 1, defaults)
	})
}

func TestGeneratedOperationsRejectInvalidOptionsBeforeSending(t *testing.T) {
	server := newShapeServer(t)
	accountGroups := (*administrative.AccountGroupsAPIService)(&server.apiClient().Common)
	withBody := func() administrative.ApiCreateAccountGroupRequest {
		return accountGroups.CreateAccountGroup().AccountGroupRequest(*administrative.NewAccountGroupRequest("created"))
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	cases := []struct {
		name    string
		send    func() error
		wantErr error
		wantMsg string
	}{
		{
			name: "empty bearer token",
			send: func() error {
				_, _, err := accountGroups.GetAccountGroups().WithBearerToken("").Execute()
				return err
			},
			wantErr: client.ErrEmptyAuthorization,
		},
		{
			name: "blank Authorization header",
			send: func() error {
				_, err := accountGroups.DeleteAccountGroup("ag-1").WithHeader("Authorization", " ").Execute()
				return err
			},
			wantErr: client.ErrEmptyAuthorization,
		},
		{
			name: "bearer token and Authorization header",
			send: func() error {
				_, _, err := withBody().WithBearerToken(callToken).WithHeader("Authorization", "Bearer raw").Execute()
				return err
			},
			wantErr: client.ErrAuthConflict,
		},
		{
			name: "Accept media range in a list",
			send: func() error {
				_, _, err := accountGroups.GetAccountGroups().WithAccept("application/json, */*;q=0.1").Execute()
				return err
			},
			wantMsg: "media range",
		},
		{
			name: "Content-Type on an operation without a request body",
			send: func() error {
				_, err := accountGroups.DeleteAccountGroup("ag-1").WithHeader("Content-Type", "application/json").Execute()
				return err
			},
			wantMsg: "not declared",
		},
		{
			name: "incompatible Content-Type on a request body",
			send: func() error {
				_, _, err := withBody().WithHeader("content-type", "application/xml").Execute()
				return err
			},
			wantMsg: "Content-Type",
		},
		{
			name: "canceled context",
			send: func() error {
				_, err := accountGroups.DeleteAccountGroup("ag-1").ExecuteContext(canceled)
				return err
			},
			wantErr: context.Canceled,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			err := test.send()
			if err == nil {
				t.Fatal("expected an error")
			}
			if test.wantErr != nil && !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if test.wantMsg != "" && !strings.Contains(err.Error(), test.wantMsg) {
				t.Fatalf("error = %v, want it to mention %q", err, test.wantMsg)
			}
			if requests := server.take(); len(requests) != 0 {
				t.Fatalf("server received %d request(s), want 0", len(requests))
			}
		})
	}
}

func TestGeneratedOptionsReplacesEarlierSettings(t *testing.T) {
	server := newShapeServer(t)
	accountGroups := (*administrative.AccountGroupsAPIService)(&server.apiClient().Common)

	_, _, err := accountGroups.GetAccountGroups().
		WithHeader("X-Early", "dropped").
		WithBearerToken(callToken).
		Options(client.CallOptions{}.WithHeader("X-Request-ID", "from-options")).
		WithAccept("application/json").
		Execute()
	if err != nil {
		t.Fatal(err)
	}
	requests := server.take()
	assertSent(t, requests, 1, sentWant{requestID: "from-options", auth: "Bearer " + configuredToken, accept: "application/json"})
	if got := requests[0].header.Get("X-Early"); got != "" {
		t.Fatalf("X-Early = %q, want Options to replace it", got)
	}
}

func TestGeneratedBuilderReusedConcurrently(t *testing.T) {
	server := newShapeServer(t)
	accountGroups := (*administrative.AccountGroupsAPIService)(&server.apiClient().Common)
	shared := accountGroups.GetAccountGroups().
		WithHeader("X-Request-ID", "shared").
		WithBearerToken("shared-token")

	const calls = 16
	var wg sync.WaitGroup
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("call-%02d", i)
			wantAuth := "Bearer shared-token"
			call := shared.WithHeader("X-Call-ID", id)
			if i%2 == 0 {
				wantAuth = "Bearer token-" + id
				call = call.WithBearerToken("token-" + id)
			}
			_, resp, err := call.Execute()
			if err != nil {
				t.Error(err)
				return
			}
			if got := resp.Header.Get("X-Echo-Call"); got != id {
				t.Errorf("call %s: server saw X-Call-ID %q", id, got)
			}
			if got := resp.Header.Get("X-Echo-Authorization"); got != wantAuth {
				t.Errorf("call %s: server saw Authorization %q, want %q", id, got, wantAuth)
			}
		}(i)
	}
	wg.Wait()
	if requests := server.take(); len(requests) != calls {
		t.Fatalf("server received %d request(s), want %d", len(requests), calls)
	}

	if _, _, err := shared.Execute(); err != nil {
		t.Fatal(err)
	}
	requests := server.take()
	assertSent(t, requests, 1, sentWant{requestID: "shared", auth: "Bearer shared-token", accept: defaultAccept})
	if got := requests[0].header.Get("X-Call-ID"); got != "" {
		t.Fatalf("X-Call-ID = %q leaked into the shared builder", got)
	}
}
