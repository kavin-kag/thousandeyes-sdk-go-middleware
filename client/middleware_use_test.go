package client

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
)

// hookLog records the order in which named hooks run.
type hookLog struct {
	mu     sync.Mutex
	events []string
}

func (l *hookLog) hook(name string) Middleware {
	return orderHook{name: name, order: &l.events, mu: &l.mu}
}

// take returns what ran since the last call, as one comma separated line.
func (l *hookLog) take() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	got := strings.Join(l.events, ", ")
	l.events = nil
	return got
}

func sendThrough(t *testing.T, api *APIClient, url string) {
	t.Helper()
	response, err := call(t, api, context.Background(), http.MethodGet, url, "")
	if err != nil || response.StatusCode != http.StatusNoContent {
		t.Fatalf("CallAPI() = %v, %v, want the 204 response", response, err)
	}
}

func TestUseRunsAfterConfigurationMiddleware(t *testing.T) {
	server := newAttemptServer(t, alwaysStatus(http.StatusNoContent, nil))
	log := &hookLog{}
	cfg := NewConfiguration().
		WithMiddleware(log.hook("config1")).
		WithMiddleware(log.hook("config2"))
	api := NewAPIClient(cfg)
	api.Use(log.hook("use1"), log.hook("use2"))

	sendThrough(t, api, server.URL)

	want := "config1 request, config2 request, use1 request, use2 request, " +
		"use2 response, use1 response, config2 response, config1 response"
	if got := log.take(); got != want {
		t.Fatalf("hooks ran as\n  %s\nwant\n  %s", got, want)
	}
}

func TestUseAffectsOnlyTheClientItIsCalledOn(t *testing.T) {
	server := newAttemptServer(t, alwaysStatus(http.StatusNoContent, nil))
	log := &hookLog{}
	cfg := NewConfiguration().WithMiddleware(log.hook("config"))
	first := NewAPIClient(cfg)
	second := NewAPIClient(cfg)
	first.Use(log.hook("first"))

	sendThrough(t, second, server.URL)
	if got, want := log.take(), "config request, config response"; got != want {
		t.Fatalf("second client ran %s, want %s", got, want)
	}

	sendThrough(t, first, server.URL)
	if got, want := log.take(), "config request, first request, first response, config response"; got != want {
		t.Fatalf("first client ran %s, want %s", got, want)
	}

	// Use changed neither the configuration nor clients created from it later.
	if got := len(cfg.middlewareSnapshot()); got != 1 {
		t.Fatalf("configuration has %d hooks after Use, want 1", got)
	}
	sendThrough(t, NewAPIClient(cfg), server.URL)
	if got, want := log.take(), "config request, config response"; got != want {
		t.Fatalf("a later client ran %s, want %s", got, want)
	}
}

func TestMiddlewareAddedToConfigurationAfterNewAPIClientIsNotApplied(t *testing.T) {
	server := newAttemptServer(t, alwaysStatus(http.StatusNoContent, nil))
	log := &hookLog{}
	cfg := NewConfiguration().WithMiddleware(log.hook("early"))
	existing := NewAPIClient(cfg)
	cfg.WithMiddleware(log.hook("late"))

	sendThrough(t, existing, server.URL)
	if got, want := log.take(), "early request, early response"; got != want {
		t.Fatalf("existing client ran %s, want %s", got, want)
	}

	sendThrough(t, NewAPIClient(cfg), server.URL)
	want := "early request, late request, late response, early response"
	if got := log.take(); got != want {
		t.Fatalf("new client ran %s, want %s", got, want)
	}
}

func TestNilMiddlewareIsIgnored(t *testing.T) {
	server := newAttemptServer(t, alwaysStatus(http.StatusNoContent, nil))
	log := &hookLog{}
	cfg := NewConfiguration().WithMiddleware(nil, log.hook("config"))
	api := NewAPIClient(cfg)
	api.Use(nil)
	api.Use(MiddlewareFuncs{}, nil, log.hook("use"))

	sendThrough(t, api, server.URL)

	want := "config request, use request, use response, config response"
	if got := log.take(); got != want {
		t.Fatalf("hooks ran as\n  %s\nwant\n  %s", got, want)
	}
}

func TestConcurrentRegistrationOnOneConfiguration(t *testing.T) {
	const workers, perWorker = 8, 25
	cfg := NewConfiguration()
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				cfg.WithMiddleware(MiddlewareFuncs{})
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				_ = cfg.middlewareSnapshot()
			}
		}()
	}
	wg.Wait()
	if got := len(cfg.middlewareSnapshot()); got != workers*perWorker {
		t.Fatalf("configuration has %d hooks, want %d", got, workers*perWorker)
	}
}
