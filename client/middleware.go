package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/http/httputil"
	"reflect"
	"sync"
)

const (
	// DefaultPeekLimit is the limit PeekResponseBody uses when limit is 0 or less.
	DefaultPeekLimit = int64(1 << 20)
)

// ErrPeekLimitExceeded is returned by PeekResponseBody when the response body is
// longer than the limit. The whole body stays readable.
var ErrPeekLimitExceeded = errors.New("client: response body exceeds the peek limit")

// ErrNilHookResponse is returned when a response hook that received a response
// or an error returns a nil response and a nil error. The SDK does not retry
// the call.
var ErrNilHookResponse = errors.New("client: response hook returned a nil response and a nil error")

// maxUnwrapDepth bounds the Unwrap chain followed when comparing bodies.
const maxUnwrapDepth = 64

// middlewareHalt stops the SDK retry layer. The wrapped error is the hook
// error returned to the caller. Its text is the wrapped error's text. unsent
// is set when the attempt failed before it reached the transport.
type middlewareHalt struct {
	err    error
	unsent bool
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
// Response receives the same *http.Request that Request received for that
// attempt, so a hook can keep per-attempt state, such as a start time or a
// trace span, keyed by that pointer. Response runs for every attempt whose
// Request completed, so such state can always be released there.
//
// When Request returns an error, later request hooks are skipped, the transport
// is not called, and the SDK does not retry. Response is then called in reverse
// order only for hooks whose Request completed. The original Request error is
// preserved: errors.Is reports it even if an unwind hook also fails. A fallback
// response returned during that unwind is discarded and its body is closed.
// That attempt was not sent, so the error has no "giving up after N
// attempt(s)" text. Through the SDK HTTP client it is a *url.Error around the
// request-hook error.
//
// Response may replace the response and the error. Every response hook runs,
// in reverse registration order, including when a hook returns a new error.
// Each hook receives the response and error returned by the hook closer to
// the transport. Return the error argument unchanged to keep the SDK retry
// decision. Unchanged means the same error value; the comparison does not
// panic on a concrete type that holds a slice, map, or function, and an
// equal value of a comparable type counts as unchanged. If any hook
// introduces an error, the SDK makes only one attempt, even when a later
// hook returns nil. That introduced error is preserved. If a later hook
// returns a different error, both are joined and errors.Is reports the
// first introduced error. A hook that receives a response or an error and
// returns a nil response and a nil error introduces ErrNilHookResponse.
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
// PeekResponseBody does that for a body of any size. The SDK closes an
// unsent request body after a request-hook failure. A request hook that
// replaces Body with a reader that does not unwrap to the previous body
// leaves that previous body for the SDK to close. Hooks must not close
// the body the SDK still owns.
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
	if c == nil || c.hooks == nil || len(middleware) == 0 {
		return
	}
	c.hooks.mu.Lock()
	defer c.hooks.mu.Unlock()
	c.hooks.list = append(c.hooks.list, middleware...)
}

func (c *APIClient) middlewareSnapshot() []Middleware {
	if c == nil || c.hooks == nil {
		return nil
	}
	c.hooks.mu.Lock()
	defer c.hooks.mu.Unlock()
	out := make([]Middleware, 0, len(c.hooks.list))
	for _, hook := range c.hooks.list {
		if hook != nil {
			out = append(out, hook)
		}
	}
	return out
}

// PeekResponseBody returns up to limit bytes of the response body and leaves the
// whole body readable from the start, so the SDK can still decode it. A limit of
// 0 or less uses DefaultPeekLimit.
//
// A body that fits within limit is read completely and closed, and resp.Body is
// replaced by an in-memory copy. For a longer body, PeekResponseBody returns the
// first limit bytes and an error that matches ErrPeekLimitExceeded, and later
// readers get those bytes followed by the rest of the original body. If reading
// fails, it returns the bytes read so far and that error, and later readers get
// the same bytes followed by the same error. In both of those cases, closing
// resp.Body closes the original body. The returned bytes share memory with the
// restored body, so do not modify them.
func PeekResponseBody(resp *http.Response, limit int64) ([]byte, error) {
	if resp == nil || resp.Body == nil {
		return nil, nil
	}
	if limit <= 0 {
		limit = DefaultPeekLimit
	}
	readLimit := limit
	if readLimit < math.MaxInt64 {
		// One extra byte shows whether the body is longer than limit.
		readLimit++
	}
	original := resp.Body
	data, err := io.ReadAll(io.LimitReader(original, readLimit))
	switch {
	case err != nil:
		resp.Body = &peekedBody{Reader: io.MultiReader(bytes.NewReader(data), errorReader{err: err}), original: original}
	case int64(len(data)) > limit:
		resp.Body = &peekedBody{Reader: io.MultiReader(bytes.NewReader(data), original), original: original}
		err = fmt.Errorf("%w: limit is %d bytes", ErrPeekLimitExceeded, limit)
	default:
		_ = original.Close()
		resp.Body = io.NopCloser(bytes.NewReader(data))
		resp.ContentLength = int64(len(data))
		return data, nil
	}
	if int64(len(data)) > limit {
		data = data[:limit]
	}
	return data, err
}

// peekedBody replays the bytes PeekResponseBody read, then the rest of the
// original body. Unwrap lets the SDK see that it still reads the original body.
type peekedBody struct {
	io.Reader
	original io.ReadCloser
}

func (b *peekedBody) Close() error {
	return b.original.Close()
}

func (b *peekedBody) Unwrap() io.ReadCloser {
	return b.original
}

type errorReader struct {
	err error
}

func (r errorReader) Read([]byte) (int, error) {
	return 0, r.err
}

func runRequestHooks(chain []Middleware, req *http.Request) error {
	for i, hook := range chain {
		previous := req.Body
		if err := hook.Request(req); err != nil {
			closeReplacedRequestBody(previous, req.Body)
			unwound := unwindRequestHooks(chain[:i], req, err)
			closeUnsentBody(req)
			return unwound
		}
		closeReplacedRequestBody(previous, req.Body)
	}
	return nil
}

func closeReplacedRequestBody(previous, next io.ReadCloser) {
	if skipBody(previous) {
		return
	}
	if sameReadCloser(previous, next) {
		return
	}
	if skipBody(next) {
		closeReader(previous)
		return
	}
	if bodyDependsOn(next, previous) {
		return
	}
	closeReader(previous)
}

func unwindRequestHooks(chain []Middleware, req *http.Request, reqErr error) error {
	var secondary error
	for i := len(chain) - 1; i >= 0; i-- {
		resp, hookErr := chain[i].Response(req, nil, reqErr)
		if resp != nil {
			closeReader(resp.Body)
		}
		if hookErr != nil && !sameError(hookErr, reqErr) && !errors.Is(hookErr, reqErr) {
			secondary = errors.Join(secondary, hookErr)
		}
	}
	if secondary == nil {
		return reqErr
	}
	return errors.Join(reqErr, secondary)
}

func runResponseHooks(chain []Middleware, req *http.Request, resp *http.Response, err error) (*http.Response, bool, error) {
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
		if nextResp == nil && nextErr == nil && (previousResp != nil || inErr != nil) {
			nextErr = ErrNilHookResponse
		}
		if nextErr != nil && !sameError(nextErr, inErr) && introduced == nil {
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
		} else if !sameError(err, introduced) && !errors.Is(err, introduced) {
			err = errors.Join(introduced, err)
		}
		return resp, true, err
	}
	return resp, false, err
}

func ensureOnceBody(resp *http.Response) io.ReadCloser {
	if resp == nil || skipBody(resp.Body) {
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
	if skipBody(previous) {
		return false
	}
	if sameReadCloser(previous, next) {
		return false
	}
	if skipBody(next) {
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
	originals := unwrapChain(original)
	for _, current := range unwrapChain(body) {
		for _, candidate := range originals {
			if sameReadCloser(current, candidate) {
				return true
			}
		}
	}
	return false
}

// unwrapChain returns body followed by the bodies it unwraps to. It stops at a
// body it has already seen, or after maxUnwrapDepth bodies.
func unwrapChain(body io.ReadCloser) []io.ReadCloser {
	var chain []io.ReadCloser
	for current := body; current != nil && len(chain) < maxUnwrapDepth; current = unwrapReadCloser(current) {
		for _, seen := range chain {
			if sameReadCloser(seen, current) {
				return chain
			}
		}
		chain = append(chain, current)
	}
	return chain
}

// sameError and sameReadCloser compare interface values without ==, which
// panics when the concrete type holds a slice, map, or function.
func sameError(a, b error) bool {
	return sameValue(reflect.ValueOf(a), reflect.ValueOf(b))
}

func sameReadCloser(a, b io.ReadCloser) bool {
	return sameValue(reflect.ValueOf(a), reflect.ValueOf(b))
}

// sameValue uses == semantics when they cannot panic. Slices, maps, and
// functions are the same when they share storage or code. Structs, arrays,
// and interfaces that hold them are compared element by element.
func sameValue(a, b reflect.Value) bool {
	if !a.IsValid() || !b.IsValid() {
		return a.IsValid() == b.IsValid()
	}
	if a.Type() != b.Type() {
		return false
	}
	if a.Comparable() {
		return a.Equal(b)
	}
	switch a.Kind() {
	case reflect.Slice:
		return a.Pointer() == b.Pointer() && a.Len() == b.Len()
	case reflect.Map, reflect.Func:
		return a.Pointer() == b.Pointer()
	case reflect.Interface:
		return sameValue(a.Elem(), b.Elem())
	case reflect.Struct:
		for i := 0; i < a.NumField(); i++ {
			if !sameValue(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Array:
		for i := 0; i < a.Len(); i++ {
			if !sameValue(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	}
	return false
}

func skipBody(r io.ReadCloser) bool {
	return r == nil || sameReadCloser(r, http.NoBody)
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
	if skipBody(body) {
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

func ensureReplayable(ctx context.Context, req *http.Request) error {
	if skipBody(req.Body) {
		return nil
	}
	if req.GetBody != nil {
		return nil
	}
	if ctx == nil {
		ctx = req.Context()
	}
	data, err := readAllWithContext(ctx, req.Body)
	if err != nil {
		return err
	}
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	}
	req.ContentLength = int64(len(data))
	req.Body = io.NopCloser(bytes.NewReader(data))
	return nil
}

func readAllWithContext(ctx context.Context, body io.ReadCloser) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		_ = closeReaderResult(body)
		return nil, err
	}
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, err := io.ReadAll(body)
		done <- result{data, err}
	}()
	select {
	case <-ctx.Done():
		// Close the body, but do not wait for ReadAll. Close does not always
		// unblock a pending read, and the call must still return on cancel.
		closeErr := closeReaderResult(body)
		if closeErr != nil {
			return nil, errors.Join(ctx.Err(), closeErr)
		}
		return nil, ctx.Err()
	case res := <-done:
		closeErr := closeReaderResult(body)
		if res.err != nil {
			return res.data, res.err
		}
		return res.data, closeErr
	}
}

func cloneAttempt(req *http.Request) (*http.Request, error) {
	// Clone copies the header map. Hooks must not mutate the request the
	// retry layer reuses across attempts.
	clone := req.Clone(req.Context())
	if req.GetBody != nil {
		body, err := req.GetBody()
		if err != nil {
			if !skipBody(req.Body) {
				closeReader(req.Body)
				req.Body = http.NoBody
			}
			return nil, err
		}
		// CallAPI nils Body and closes the logical body. Direct HTTPClient.Do
		// does not, so close the body this attempt replaced, including when
		// GetBody fails. Identity, not ==, so a value-type wrapper that holds
		// a slice, map, or function does not panic.
		if !skipBody(req.Body) && !sameReadCloser(req.Body, body) {
			closeReader(req.Body)
			req.Body = http.NoBody
		}
		clone.Body = body
		clone.GetBody = req.GetBody
		return clone, nil
	}
	// No GetBody. The body on this request is the one for this attempt.
	// retryablehttp rewinds a one-shot body before calling the transport.
	// Clone copied Trailer. Chunked trailers are filled while that shared
	// body is read, so the transport must see the live map, not the empty copy.
	clone.Body = req.Body
	clone.Trailer = req.Trailer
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
	_ = closeReaderResult(body)
}
