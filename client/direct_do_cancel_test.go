package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A client used directly, without CallAPI, buffers a one-shot request body so
// the SDK can send it again on retry. That read must end when the request
// context ends, even when closing the body does not unblock a pending Read.

func unreachableServer(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("request was sent although its body never finished buffering")
	}))
	t.Cleanup(server.Close)
	return server
}

// readStart reports when Read begins, then reads the wrapped body.
// Tests wait on started before they cancel, so they do not guess with Sleep.
type readStart struct {
	io.ReadCloser
	started chan struct{}
	once    sync.Once
}

func (r *readStart) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.started) })
	return r.ReadCloser.Read(p)
}

func waitForRead(t *testing.T, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("buffering did not start")
	}
}

func doInBackground(httpClient *http.Client, req *http.Request) <-chan error {
	done := make(chan error, 1)
	go func() {
		resp, err := httpClient.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		done <- err
	}()
	return done
}

func TestDirectDoReturnsWhenCancelDoesNotUnblockBodyRead(t *testing.T) {
	server := unreachableServer(t)
	body := &stuckBody{unblock: make(chan struct{})}
	t.Cleanup(func() { close(body.unblock) })
	started := make(chan struct{})
	reqBody := &readStart{ReadCloser: body, started: started}
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/stuck", reqBody)
	if err != nil {
		t.Fatal(err)
	}
	done := doInBackground(NewRetryAPIClient(server.Client()), req)
	waitForRead(t, started)
	cancel()
	select {
	case err = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Do stayed blocked after cancel because Close did not unblock Read")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if !body.closed.Load() {
		t.Fatal("expected the stuck body to be closed")
	}
}

func TestDirectDoClosesCanceledBodyOnce(t *testing.T) {
	server := unreachableServer(t)
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	started := make(chan struct{})
	body := &countingCloser{ReadCloser: &readStart{ReadCloser: pr, started: started}}
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/pipe", body)
	if err != nil {
		t.Fatal(err)
	}
	done := doInBackground(NewRetryAPIClient(server.Client()), req)
	waitForRead(t, started)
	cancel()
	select {
	case err = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Do ignored the context cancel while buffering the body")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if got := body.closed.Load(); got != 1 {
		t.Fatalf("body close count = %d, want 1", got)
	}
}

func TestDirectDoReturnsWhenContextIsAlreadyCanceled(t *testing.T) {
	server := unreachableServer(t)
	body := &countingCloser{ReadCloser: io.NopCloser(strings.NewReader("never read"))}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/canceled", body)
	if err != nil {
		t.Fatal(err)
	}
	_, err = NewRetryAPIClient(server.Client()).Do(req)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if got := body.closed.Load(); got != 1 {
		t.Fatalf("body close count = %d, want 1", got)
	}
}

func TestDirectDoClientTimeoutEndsBodyBuffering(t *testing.T) {
	server := unreachableServer(t)
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	req, err := http.NewRequest(http.MethodPost, server.URL+"/slow", pr)
	if err != nil {
		t.Fatal(err)
	}
	httpClient := NewRetryAPIClient(server.Client())
	httpClient.Timeout = 100 * time.Millisecond
	select {
	case err = <-doInBackground(httpClient, req):
	case <-time.After(2 * time.Second):
		t.Fatal("Do ignored the client Timeout while buffering the body")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
}

func TestDirectDoBuffersOneShotBodyWithoutChangingTheCallersRequest(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(data))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	req, err := http.NewRequest(http.MethodPost, server.URL+"/once", io.NopCloser(strings.NewReader("payload")))
	if err != nil {
		t.Fatal(err)
	}
	wantLength := req.ContentLength
	resp, err := NewRetryAPIClient(server.Client()).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	if req.GetBody != nil {
		t.Fatal("Do gave the caller's request a GetBody")
	}
	if req.ContentLength != wantLength {
		t.Fatalf("caller's ContentLength = %d, want %d", req.ContentLength, wantLength)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 1 || bodies[0] != "payload" {
		t.Fatalf("server bodies = %#v, want one payload", bodies)
	}
}

func TestDirectDoWithRetriesDisabledStreamsTheBody(t *testing.T) {
	lengths := make(chan int64, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		lengths <- r.ContentLength
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	req, err := http.NewRequest(http.MethodPost, server.URL+"/stream", io.NopCloser(strings.NewReader("payload")))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := newSDKHTTPClient(server.Client(), &RetryConfig{Disabled: true}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	// A body of unknown length reaches the server as a chunked stream, with
	// ContentLength -1. Buffering it first would have given it a length.
	if got := <-lengths; got != -1 {
		t.Fatalf("server ContentLength = %d, want -1: the SDK buffered a body it should stream", got)
	}
}

// waitForGoroutines fails unless the goroutine count falls back to limit. It
// polls because a goroutine that was told to stop needs a moment to exit.
func waitForGoroutines(t *testing.T, limit int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		got := runtime.NumGoroutine()
		if got <= limit {
			return
		}
		if time.Now().After(deadline) {
			stacks := make([]byte, 1<<16)
			stacks = stacks[:runtime.Stack(stacks, true)]
			t.Fatalf("%d goroutines remain, want at most %d:\n%s", got, limit, stacks)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDirectDoCancelLeavesNoGoroutinesBehind(t *testing.T) {
	var reject atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		if reject.Load() {
			t.Error("request arrived after buffering started and the context was canceled")
		}
	}))
	t.Cleanup(server.Close)
	httpClient := NewRetryAPIClient(server.Client())
	baseline := runtime.NumGoroutine()

	cancelWhileBuffering := func(started <-chan struct{}, body io.ReadCloser) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/leak", body)
		if err != nil {
			t.Fatal(err)
		}
		done := doInBackground(httpClient, req)
		waitForRead(t, started)
		reject.Store(true)
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("Do stayed blocked after cancel")
		}
		reject.Store(false)
	}

	// Closing a pipe unblocks its pending Read, so each buffering goroutine
	// ends on its own.
	const calls = 20
	for i := 0; i < calls; i++ {
		reader, _ := io.Pipe()
		started := make(chan struct{})
		cancelWhileBuffering(started, &readStart{ReadCloser: reader, started: started})
	}
	waitForGoroutines(t, baseline)

	// A body that ignores Close keeps its Read goroutine until Read returns.
	// Each call still returns, and nothing stays behind once Read is released.
	stuck := make([]*stuckBody, calls)
	for i := range stuck {
		stuck[i] = &stuckBody{unblock: make(chan struct{})}
		started := make(chan struct{})
		cancelWhileBuffering(started, &readStart{ReadCloser: stuck[i], started: started})
	}
	for _, body := range stuck {
		close(body.unblock)
	}
	waitForGoroutines(t, baseline)
}

func TestReplayableCopy(t *testing.T) {
	t.Run("no body", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodGet, "https://example.test/", nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := replayableCopy(req)
		if err != nil || got != req {
			t.Fatalf("replayableCopy = %p, %v; want the same request", got, err)
		}
	})
	t.Run("body that can be sent again", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodPost, "https://example.test/", strings.NewReader("again"))
		if err != nil {
			t.Fatal(err)
		}
		if req.GetBody == nil {
			t.Fatal("test setup: strings.Reader should give the request a GetBody")
		}
		got, err := replayableCopy(req)
		if err != nil || got != req {
			t.Fatalf("replayableCopy = %p, %v; want the same request", got, err)
		}
	})
	t.Run("one-shot body", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodPost, "https://example.test/", io.NopCloser(strings.NewReader("once")))
		if err != nil {
			t.Fatal(err)
		}
		got, err := replayableCopy(req)
		if err != nil {
			t.Fatal(err)
		}
		if got == req {
			t.Fatal("replayableCopy modified the caller's request instead of copying it")
		}
		if req.GetBody != nil {
			t.Fatal("the caller's request gained a GetBody")
		}
		if got.GetBody == nil || got.ContentLength != int64(len("once")) {
			t.Fatalf("copy GetBody = %v, ContentLength = %d", got.GetBody != nil, got.ContentLength)
		}
		for attempt := 0; attempt < 2; attempt++ {
			body, err := got.GetBody()
			if err != nil {
				t.Fatal(err)
			}
			data, _ := io.ReadAll(body)
			if string(data) != "once" {
				t.Fatalf("attempt %d body = %q, want %q", attempt, data, "once")
			}
		}
	})
}
