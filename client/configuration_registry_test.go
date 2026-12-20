package client

import (
	"runtime"
	"testing"
	"time"
)

func TestNewAPIClientDoesNotKeepAConfigurationWithoutMiddleware(t *testing.T) {
	cfg := NewConfiguration()
	_ = NewAPIClient(cfg)
	if _, kept := configurationMiddleware.Load(cfg); kept {
		t.Fatal("a Configuration without middleware was added to the middleware table")
	}
}

func TestConfigurationUsedOnlyToCreateAClientIsCollected(t *testing.T) {
	collected := make(chan struct{}, 1)
	func() {
		cfg := NewConfiguration()
		runtime.SetFinalizer(cfg, func(*Configuration) { collected <- struct{}{} })
		_ = NewAPIClient(cfg)
	}()
	deadline := time.After(5 * time.Second)
	for {
		runtime.GC()
		select {
		case <-collected:
			return
		case <-deadline:
			t.Fatal("a Configuration used only to create a client was never collected")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestWithMiddlewareRegistersOnlyWhenGivenHooks(t *testing.T) {
	cfg := NewConfiguration().WithMiddleware()
	if _, kept := configurationMiddleware.Load(cfg); kept {
		t.Fatal("WithMiddleware with no hooks added the Configuration to the middleware table")
	}
	if got := cfg.middlewareSnapshot(); len(got) != 0 {
		t.Fatalf("snapshot has %d hooks, want 0", len(got))
	}

	cfg.WithMiddleware(MiddlewareFuncs{}).WithMiddleware(MiddlewareFuncs{}, MiddlewareFuncs{})
	if got := cfg.middlewareSnapshot(); len(got) != 3 {
		t.Fatalf("snapshot has %d hooks, want 3", len(got))
	}
}

func TestConfigurationMiddlewareSnapshotIsACopy(t *testing.T) {
	cfg := NewConfiguration().WithMiddleware(MiddlewareFuncs{})
	snapshot := cfg.middlewareSnapshot()
	snapshot[0] = nil
	cfg.WithMiddleware(MiddlewareFuncs{})
	if got := cfg.middlewareSnapshot(); len(got) != 2 || got[0] == nil {
		t.Fatalf("registered hooks changed through a snapshot: %v", got)
	}
}

func TestConfigurationCopyDoesNotCarryMiddleware(t *testing.T) {
	cfg := NewConfiguration().WithMiddleware(MiddlewareFuncs{})
	copied := *cfg
	if got := copied.middlewareSnapshot(); len(got) != 0 {
		t.Fatalf("a copy carried %d hooks, want 0", len(got))
	}

	copied.WithMiddleware(MiddlewareFuncs{}, MiddlewareFuncs{})
	if got := len(cfg.middlewareSnapshot()); got != 1 {
		t.Fatalf("original has %d hooks after the copy registered two, want 1", got)
	}
	if got := len(copied.middlewareSnapshot()); got != 2 {
		t.Fatalf("copy has %d hooks, want 2", got)
	}
}

func TestNilConfigurationMiddleware(t *testing.T) {
	var cfg *Configuration
	if got := cfg.WithMiddleware(MiddlewareFuncs{}); got != nil {
		t.Fatalf("WithMiddleware on a nil Configuration = %v, want nil", got)
	}
	if got := cfg.middlewareSnapshot(); got != nil {
		t.Fatalf("snapshot of a nil Configuration = %v, want nil", got)
	}
}
