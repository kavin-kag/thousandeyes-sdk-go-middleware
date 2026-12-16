package client

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"sync"
)

const (
	// DefaultPeekLimit is the maximum response body PeekResponseBody will buffer.
	DefaultPeekLimit = int64(1 << 20)
)

// middlewareHalt stops the SDK retry layer. The wrapped error is the hook
// error returned to the caller. Its text is the wrapped error's text.
type middlewareHalt struct {
	err error
}

func (e *middlewareHalt) Error() string {
	if e == nil || e.err == nil {
		return "client: middleware stopped the call"
	}
	return e.err.Error()
}

func (e *middlewareHalt) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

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
// Response may replace the response and the error. Every response hook runs,
// in reverse registration order, including when a hook returns a new error.
// Each hook receives the response and error returned by the hook closer to
// the transport. Return the error argument unchanged to keep the SDK retry
// decision. If any hook introduces an error, the SDK makes only one attempt,
// even when a later hook returns nil. That introduced error is preserved.
// errors.Is reports it.
//
// A hook that drops a response (returns a nil *http.Response) leaves a body
// the caller will not read; the SDK closes it. A hook that returns a new
// *http.Response whose body does not unwrap to the previous body also
// discards that previous body, and the SDK closes it. Wrapping resp.Body
// on the same *http.Response in an io.ReadCloser does not close the
// network body. Unwrap() io.ReadCloser is not required for that wrapper
// to stay readable. A hook that replaces Body on the same response should
// close the previous body itself. The body returned to the caller stays
// open.
//
// Through the SDK HTTP client, CallAPI returns a nil response for that new
// error. net/http discards a response paired with a RoundTrip error, so the
// SDK closes the body before returning. With retries enabled the error text
// includes "giving up after 1 attempt(s)" and is wrapped by *url.Error. With
// retries disabled the error is a *url.Error whose text is the hook error.
// A replaced non-SDK client does not use that HTTP client: CallAPI returns
// the response the hook returned and an error that unwraps to the hook error.
//
// A hook that reads resp.Body must restore it before returning.
// PeekResponseBody does that within DefaultPeekLimit. The SDK closes an
// unsent request body after a request-hook failure. Hooks must not close
// that body.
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
	// Unlike a request-hook failure, a new response error does not skip the
	// remaining hooks. Registration order A, B, C still finishes C, B, A.
	// An error introduced by any hook stays sticky. A later nil does not clear
	// it and does not allow another attempt.
	var introduced error
	for i := len(chain) - 1; i >= 0; i-- {
		previousResp := resp
		previousBody := ensureOnceBody(resp)
		inErr := err
		nextResp, nextErr := chain[i].Response(req, resp, err)
		if nextErr != nil && nextErr != inErr && introduced == nil {
			introduced = nextErr
		}
		var nextBody io.ReadCloser
		if nextResp != nil {
			nextBody = nextResp.Body
		}
		// Close a body the caller will not read. A wrapper on the same
		// *http.Response, with or without Unwrap(), still needs the
		// network body. A new *http.Response that unwraps back to this
		// body still needs it too. Hooks that replace Body on the same
		// response close the previous body themselves.
		if abandonedBody(previousResp, previousBody, nextResp, nextBody) {
			closeReader(previousBody)
		}
		resp, err = nextResp, nextErr
	}
	if introduced != nil {
		if err == nil {
			err = introduced
		}
		return resp, err, true
	}
	return resp, err, false
}

func ensureOnceBody(resp *http.Response) io.ReadCloser {
	if resp == nil || resp.Body == nil || resp.Body == http.NoBody {
		if resp == nil {
			return nil
		}
		return resp.Body
	}
	if _, ok := resp.Body.(*onceReadCloser); ok {
		return resp.Body
	}
	wrapped := &onceReadCloser{body: resp.Body}
	resp.Body = wrapped
	return wrapped
}

func abandonedBody(previousResp *http.Response, previous io.ReadCloser, nextResp *http.Response, next io.ReadCloser) bool {
	if previous == nil || previous == http.NoBody || previous == next {
		return false
	}
	if next == nil || next == http.NoBody {
		return true
	}
	if bodyDependsOn(next, previous) {
		return false
	}
	// Same response, different body, no Unwrap: treat it as a wrapper so
	// later reads do not fail with "http: read on closed response body".
	if previousResp != nil && previousResp == nextResp {
		return false
	}
	return true
}

func bodyDependsOn(body, original io.ReadCloser) bool {
	if body == nil || original == nil {
		return false
	}
	originals := map[io.ReadCloser]struct{}{}
	for current := original; current != nil; current = unwrapReadCloser(current) {
		if _, seen := originals[current]; seen {
			break
		}
		originals[current] = struct{}{}
	}
	seen := map[io.ReadCloser]struct{}{}
	for current := body; current != nil; current = unwrapReadCloser(current) {
		if _, already := seen[current]; already {
			return false
		}
		seen[current] = struct{}{}
		if _, depends := originals[current]; depends {
			return true
		}
	}
	return false
}

func unwrapReadCloser(body io.ReadCloser) io.ReadCloser {
	unwrapper, ok := body.(interface{ Unwrap() io.ReadCloser })
	if !ok || unwrapper == nil {
		return nil
	}
	return unwrapper.Unwrap()
}

// onceReadCloser closes the underlying body on the first Close.
// PeekResponseBody and a later hook can both close a replaced body.
type onceReadCloser struct {
	body io.ReadCloser
	once sync.Once
	err  error
}

func (c *onceReadCloser) Read(p []byte) (int, error) {
	if c == nil || c.body == nil {
		return 0, io.EOF
	}
	return c.body.Read(p)
}

func (c *onceReadCloser) Close() error {
	if c == nil {
		return nil
	}
	c.once.Do(func() {
		c.err = closeReaderResult(c.body)
	})
	return c.err
}

func (c *onceReadCloser) Unwrap() io.ReadCloser {
	if c == nil {
		return nil
	}
	return c.body
}

func closeReaderResult(body io.ReadCloser) error {
	if body == nil || body == http.NoBody {
		return nil
	}
	return body.Close()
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

func (c *APIClient) logResponse(resp *http.Response) error {
	if c.cfg == nil || !c.cfg.Debug || resp == nil || resp.Body == nil {
		return nil
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(body))
	if err != nil {
		log.Printf("failed to dump response for debug logging: %v", err)
		return err
	}
	dumpResp := *resp
	dumpResp.Header = resp.Header.Clone()
	dumpResp.Body = io.NopCloser(bytes.NewReader(body))
	dump, err := httputil.DumpResponse(&dumpResp, true)
	if err != nil {
		log.Printf("failed to dump response for debug logging: %v", err)
		return err
	}
	log.Printf("\n%s\n", string(redactSensitiveData(dump)))
	return nil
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
	// Clone copies the header map. Hooks must not mutate the request the
	// retry layer reuses across attempts.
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
	// No GetBody. The body on this request is the one for this attempt.
	// retryablehttp rewinds a one-shot body before calling the transport.
	clone.Body = req.Body
	return clone, nil
}

func closeUnsentBody(req *http.Request) {
	if req == nil {
		return
	}
	closeReader(req.Body)
	req.Body = http.NoBody
}

func closeReader(body io.ReadCloser) {
	if body == nil || body == http.NoBody {
		return
	}
	_ = body.Close()
}
