package client

import (
	"context"
	"fmt"
	"net/http"
	"sync"
)

// This sdkVersion will be updated by release.yaml
// Do not modify this line manually
var sdkVersion = "v5.0.0"

func SDKVersion() string {
	return sdkVersion
}

// Configuration stores the configuration of the API client.
//
// Every field is exported and unchanged, so unkeyed composite literals from
// other packages keep compiling, and a Configuration value can be copied at
// any time: it holds no lock and no hidden state. Middleware registered with
// WithMiddleware is not part of the value. It is kept in a table keyed by the
// *Configuration it was registered on, so a copy of the struct does not carry
// it. See WithMiddleware.
type Configuration struct {
	UserAgent  string `json:"userAgent,omitempty"`
	Debug      bool   `json:"debug,omitempty"`
	ServerURL  string
	AuthToken  string
	HTTPClient *http.Client
	Context    context.Context
	Retry      *RetryConfig
}

type configurationHooks struct {
	mu         sync.Mutex
	middleware []Middleware
}

// configurationMiddleware maps a *Configuration to the middleware registered
// on it. An entry exists only after WithMiddleware registered at least one
// hook, so creating a client from a Configuration that never used middleware
// adds nothing to it. An entry is never removed, which keeps its
// Configuration reachable; see WithMiddleware.
var configurationMiddleware sync.Map // map[*Configuration]*configurationHooks

// NewConfiguration returns a new Configuration object
func NewConfiguration() *Configuration {
	cfg := &Configuration{
		Debug:     false,
		ServerURL: "https://api.thousandeyes.com/v7",
	}
	return cfg
}

func (c *Configuration) BuildUserAgent() string {
	var sdkUserAgent = fmt.Sprintf("ThousandEyesSDK-Go/%s", SDKVersion())
	if c.UserAgent == "" {
		return sdkUserAgent
	}
	return sdkUserAgent + " " + c.UserAgent
}

func (c *Configuration) WithAuthToken(authToken string) *Configuration {
	c.AuthToken = authToken
	return c
}

func (c *Configuration) WithServerUrl(serverUrl string) *Configuration {
	c.ServerURL = serverUrl
	return c
}

// WithMiddleware registers middleware for the API clients created from this
// configuration afterwards. A client keeps the hooks it copied when it was
// created. Registration is safe for concurrent use, and hooks are never called
// while the registration lock is held.
//
// The hooks belong to this *Configuration, not to the struct value. A copy
// made with *cfg does not carry them, so call WithMiddleware on the copy. That
// also keeps the two configurations independent: hooks added to one never
// reach clients created from the other.
//
// The SDK keeps registered hooks, and with them this Configuration, for the
// life of the process. A Configuration that never registers middleware is not
// kept. Register middleware on a Configuration you create once and share. For
// a client you create per request, call APIClient.Use instead, which keeps
// nothing outside the client. Calling WithMiddleware with no hooks registers
// nothing.
func (c *Configuration) WithMiddleware(middleware ...Middleware) *Configuration {
	if c == nil || len(middleware) == 0 {
		return c
	}
	actual, _ := configurationMiddleware.LoadOrStore(c, &configurationHooks{})
	state := actual.(*configurationHooks)
	state.mu.Lock()
	defer state.mu.Unlock()
	state.middleware = append(state.middleware, middleware...)
	return c
}

// middlewareSnapshot returns a copy of the hooks registered on c. It only
// reads the table: a Configuration without hooks gets no entry, so it is not
// kept alive by the SDK.
func (c *Configuration) middlewareSnapshot() []Middleware {
	if c == nil {
		return nil
	}
	actual, ok := configurationMiddleware.Load(c)
	if !ok {
		return nil
	}
	state := actual.(*configurationHooks)
	state.mu.Lock()
	defer state.mu.Unlock()
	out := make([]Middleware, len(state.middleware))
	copy(out, state.middleware)
	return out
}
