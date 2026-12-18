package client

import (
	"context"
	"fmt"
	"net/http"
	"sync"
)

// This sdkVersion will be updated by release.yaml
// Do not modify this line manually
var sdkVersion = "v4.1.2"

func SDKVersion() string {
	return sdkVersion
}

// Configuration stores the configuration of the API client.
// Exported fields stay compatible with unkeyed composite literals from
// callers outside this package. Middleware is stored beside the struct so
// copying a Configuration value does not copy a mutex.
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

// WithMiddleware registers middleware for SDK clients created from this configuration later.
// Clients that already exist keep the snapshot they copied at construction.
// Registration is safe for concurrent use. Hooks themselves are not called under the lock.
func (c *Configuration) WithMiddleware(middleware ...Middleware) *Configuration {
	if c == nil {
		return c
	}
	state := c.hooks()
	state.mu.Lock()
	defer state.mu.Unlock()
	state.middleware = append(state.middleware, middleware...)
	return c
}

func (c *Configuration) middlewareSnapshot() []Middleware {
	if c == nil {
		return nil
	}
	state := c.hooks()
	state.mu.Lock()
	defer state.mu.Unlock()
	out := make([]Middleware, len(state.middleware))
	copy(out, state.middleware)
	return out
}

func (c *Configuration) hooks() *configurationHooks {
	actual, _ := configurationMiddleware.LoadOrStore(c, &configurationHooks{})
	return actual.(*configurationHooks)
}
