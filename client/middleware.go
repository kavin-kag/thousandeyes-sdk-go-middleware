package client

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"time"

	"github.com/hashicorp/go-retryablehttp"
)

const (
	// Match hashicorp/go-retryablehttp defaults used by the previous wrapper.
	defaultRetryMax     = 4
	defaultRetryWaitMin = 1 * time.Second
	defaultRetryWaitMax = 30 * time.Second
	responseDrainLimit  = int64(4096)
	// DefaultPeekLimit is the maximum response body PeekResponseBody will buffer.
	DefaultPeekLimit = int64(1 << 20)
)

// Middleware observes one SDK HTTP attempt.
//
// Request hooks run in registration order before the attempt. Response hooks
// run in reverse order after the attempt, including transport failures.
// A redirect inside one attempt does not call middleware again. The next SDK
// retry calls the hooks again on a fresh request clone.
//
// When Request returns an error, later request hooks are skipped, the transport
// is not called, and the SDK does not retry. Response is then called in reverse
// order only for hooks whose Request completed. The original Request error is
// preserved: errors.Is reports it even if an unwind hook also fails.
//
// Response may replace the response, the error, or both. Return the error
// argument unchanged to keep the SDK retry decision. Any other non-nil error
// ends the call with no further retry. A hook that reads resp.Body must restore
// it before returning; PeekResponseBody does that within DefaultPeekLimit.
// The SDK closes an unsent request body after a request-hook failure. Hooks
// must not close that body.
type Middleware interface {
	Request(req *http.Request) error
	Response(req *http.Request, resp *http.Response, err error) (*http.Response, error)
}

// MiddlewareFuncs adapts functions to Middleware. A nil function is a no-op.
type MiddlewareFuncs struct {
	RequestFunc  func(*http.Request) error
	ResponseFunc func(*http.Request, *http.Response, error) (*http.Response, error)
}

// Request implements Middleware.
func (m MiddlewareFuncs) Request(req *http.Request) error {
	if m.RequestFunc == nil {
		return nil
	}
	return m.RequestFunc(req)
}

// Response implements Middleware.
func (m MiddlewareFuncs) Response(req *http.Request, resp *http.Response, err error) (*http.Response, error) {
	if m.ResponseFunc == nil {
		return resp, err
	}
	return m.ResponseFunc(req, resp, err)
}

// Use appends middleware to this client. It does not change the shared
// Configuration or any other client. Concurrent calls and in-flight requests
// are safe: each attempt copies the hook list before running it, and the lock
// is not held while hooks run.
func (c *APIClient) Use(middleware ...Middleware) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.middleware = append(c.middleware, middleware...)
}

func (c *APIClient) middlewareSnapshot() []Middleware {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Middleware, 0, len(c.middleware))
	for _, hook := range c.middleware {
		if hook != nil {
			out = append(out, hook)
		}
	}
	return out
}

// PeekResponseBody reads and restores a response body so generated decoding
// still works. Bodies larger than limit are rejected and not restored.
func PeekResponseBody(resp *http.Response, limit int64) ([]byte, error) {
	if resp == nil || resp.Body == nil {
		return nil, nil
	}
	if limit <= 0 {
		limit = DefaultPeekLimit
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("client: response body exceeds %d bytes", limit)
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	resp.ContentLength = int64(len(data))
	return data, nil
}

func (c *APIClient) executeLogicalRequest(logical *http.Request) (*http.Response, error) {
	if logical == nil {
		return nil, errors.New("client: request is nil")
	}
	if err := ensureReplayable(logical); err != nil {
		return nil, err
	}
	// Clones replay through GetBody. Close the original body when the call finishes.
	defer closeUnsentBody(logical)
	if err := logical.Context().Err(); err != nil {
		return nil, err
	}

	chain := c.middlewareSnapshot()
	httpClient, allowRetry := c.transportClient()
	attempts := 1
	if allowRetry {
		attempts = c.retryMax + 1
	}
	var lastErr error

	for attempt := 0; attempt < attempts; attempt++ {
		if err := logical.Context().Err(); err != nil {
			return nil, err
		}

		req, err := cloneAttempt(logical)
		if err != nil {
			return nil, err
		}

		if hookErr := runRequestHooks(chain, req); hookErr != nil {
			return nil, hookErr
		}

		c.logRequest(req)
		resp, doErr := httpClient.Do(req)
		c.logResponse(resp)

		resp, doErr, stop := runResponseHooks(chain, req, resp, doErr)
		if stop || !allowRetry {
			return resp, doErr
		}

		shouldRetry, checkErr := retryablehttp.DefaultRetryPolicy(req.Context(), resp, doErr)
		if !shouldRetry {
			if checkErr != nil {
				drainResponse(resp)
				return nil, checkErr
			}
			return resp, doErr
		}

		lastErr = doErr
		if checkErr != nil {
			lastErr = checkErr
		}
		if attempt == attempts-1 {
			drainResponse(resp)
			break
		}

		drainResponse(resp)
		wait := thousandEyesBackoff(c.retryWaitMin, c.retryWaitMax, attempt, resp)
		timer := time.NewTimer(wait)
		select {
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		case <-timer.C:
		}
	}

	if lastErr == nil {
		lastErr = errors.New("client: retry policy requested another attempt")
	}
	target := ""
	if logical.URL != nil {
		target = logical.URL.Redacted()
	}
	return nil, fmt.Errorf("%s %s giving up after %d attempt(s): %w", logical.Method, target, attempts, lastErr)
}

func (c *APIClient) transportClient() (*http.Client, bool) {
	if c.cfg != nil && c.cfg.HTTPClient != nil && c.cfg.HTTPClient != c.configuredHTTPClient {
		return c.cfg.HTTPClient, false
	}
	return c.attemptClient, true
}

func runRequestHooks(chain []Middleware, req *http.Request) error {
	for i, hook := range chain {
		if err := hook.Request(req); err != nil {
			unwound := unwindRequestHooks(chain[:i], req, err)
			closeUnsentBody(req)
			return unwound
		}
	}
	return nil
}

func unwindRequestHooks(chain []Middleware, req *http.Request, reqErr error) error {
	var secondary error
	for i := len(chain) - 1; i >= 0; i-- {
		_, hookErr := chain[i].Response(req, nil, reqErr)
		if hookErr != nil && hookErr != reqErr && !errors.Is(hookErr, reqErr) {
			secondary = errors.Join(secondary, hookErr)
		}
	}
	if secondary == nil {
		return reqErr
	}
	return errors.Join(reqErr, secondary)
}

func runResponseHooks(chain []Middleware, req *http.Request, resp *http.Response, err error) (*http.Response, error, bool) {
	for i := len(chain) - 1; i >= 0; i-- {
		nextResp, nextErr := chain[i].Response(req, resp, err)
		introduced := nextErr != nil && nextErr != err
		resp, err = nextResp, nextErr
		if introduced {
			return resp, err, true
		}
	}
	return resp, err, false
}

func (c *APIClient) logRequest(req *http.Request) {
	if c.cfg == nil || !c.cfg.Debug {
		return
	}
	dump, err := dumpRedactedRequest(req)
	if err != nil {
		log.Printf("failed to dump request for debug logging: %v", err)
		return
	}
	log.Printf("\n%s\n", string(dump))
}

func (c *APIClient) logResponse(resp *http.Response) {
	if c.cfg == nil || !c.cfg.Debug || resp == nil || resp.Body == nil {
		return
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(body))
	if err != nil {
		log.Printf("failed to dump response for debug logging: %v", err)
		return
	}
	dumpResp := *resp
	dumpResp.Header = resp.Header.Clone()
	dumpResp.Body = io.NopCloser(bytes.NewReader(body))
	dump, err := httputil.DumpResponse(&dumpResp, true)
	if err != nil {
		log.Printf("failed to dump response for debug logging: %v", err)
		return
	}
	log.Printf("\n%s\n", string(redactSensitiveData(dump)))
}

func ensureReplayable(req *http.Request) error {
	if req.Body == nil || req.Body == http.NoBody {
		return nil
	}
	if req.GetBody != nil {
		return nil
	}
	data, err := io.ReadAll(req.Body)
	closeErr := req.Body.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	}
	req.ContentLength = int64(len(data))
	req.Body = io.NopCloser(bytes.NewReader(data))
	return nil
}

func cloneAttempt(req *http.Request) (*http.Request, error) {
	clone := req.Clone(req.Context())
	if req.GetBody != nil {
		body, err := req.GetBody()
		if err != nil {
			return nil, err
		}
		clone.Body = body
		clone.GetBody = req.GetBody
		return clone, nil
	}
	if req.Body == nil || req.Body == http.NoBody {
		clone.Body = req.Body
		return clone, nil
	}
	return nil, errors.New("client: request body cannot be replayed")
}

func closeUnsentBody(req *http.Request) {
	if req == nil || req.Body == nil || req.Body == http.NoBody {
		return
	}
	_ = req.Body.Close()
	req.Body = http.NoBody
}

func drainResponse(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, responseDrainLimit))
}
