package client

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestPeekResponseBodyReadsABodyWithinTheLimit(t *testing.T) {
	original := &closeCounter{body: "0123456789"}
	resp := &http.Response{Body: original, ContentLength: -1}

	peeked, err := PeekResponseBody(resp, 10)

	if err != nil {
		t.Fatalf("PeekResponseBody() error = %v", err)
	}
	if string(peeked) != "0123456789" {
		t.Fatalf("peeked = %q, want the whole body", peeked)
	}
	if got := original.closed.Load(); got != 1 {
		t.Fatalf("original body close count = %d, want 1 after a complete read", got)
	}
	if resp.ContentLength != 10 {
		t.Fatalf("ContentLength = %d, want 10", resp.ContentLength)
	}
	if got := readAndClose(t, resp); got != "0123456789" {
		t.Fatalf("body after the peek = %q, want the whole body", got)
	}
}

func TestPeekResponseBodyKeepsALongerBodyReadable(t *testing.T) {
	const body = "0123456789abcdefghij"
	original := &closeCounter{body: body}
	resp := &http.Response{Body: original, ContentLength: int64(len(body))}

	peeked, err := PeekResponseBody(resp, 10)

	if !errors.Is(err, ErrPeekLimitExceeded) {
		t.Fatalf("PeekResponseBody() error = %v, want ErrPeekLimitExceeded", err)
	}
	if string(peeked) != "0123456789" {
		t.Fatalf("peeked = %q, want the first 10 bytes", peeked)
	}
	if resp.ContentLength != int64(len(body)) {
		t.Fatalf("ContentLength = %d, want the original %d", resp.ContentLength, len(body))
	}
	if got := original.closed.Load(); got != 0 {
		t.Fatalf("original body close count = %d before the caller read it, want 0", got)
	}
	if got := readAndClose(t, resp); got != body {
		t.Fatalf("body after the peek = %q, want %q", got, body)
	}
	if got := original.closed.Load(); got != 1 {
		t.Fatalf("original body close count = %d, want 1", got)
	}
}

func TestPeekResponseBodyTwiceKeepsALongerBodyReadable(t *testing.T) {
	const body = "0123456789abcdefghij"
	original := &closeCounter{body: body}
	resp := &http.Response{Body: original}

	for _, limit := range []int64{4, 12} {
		if _, err := PeekResponseBody(resp, limit); !errors.Is(err, ErrPeekLimitExceeded) {
			t.Fatalf("PeekResponseBody(%d) error = %v, want ErrPeekLimitExceeded", limit, err)
		}
	}

	if got := readAndClose(t, resp); got != body {
		t.Fatalf("body after two peeks = %q, want %q", got, body)
	}
	if got := original.closed.Load(); got != 1 {
		t.Fatalf("original body close count = %d, want 1", got)
	}
}

func TestPeekResponseBodyKeepsTheReadErrorForLaterReaders(t *testing.T) {
	readErr := errors.New("connection reset")
	resp := &http.Response{Body: &failAfterRead{data: []byte(`{"partial"`), err: readErr}}

	peeked, err := PeekResponseBody(resp, 1024)

	if !errors.Is(err, readErr) {
		t.Fatalf("PeekResponseBody() error = %v, want the read error", err)
	}
	if string(peeked) != `{"partial"` {
		t.Fatalf("peeked = %q, want the bytes read before the error", peeked)
	}
	later, laterErr := io.ReadAll(resp.Body)
	if string(later) != `{"partial"` || !errors.Is(laterErr, readErr) {
		t.Fatalf("later read = %q, %v; want the same bytes and the same error", later, laterErr)
	}
	_ = resp.Body.Close()
}

func TestResponseHookPeekingALongerBodyLeavesItForTheCaller(t *testing.T) {
	body := strings.Repeat("x", 4096)
	original := &closeCounter{body: body}
	var peekedLen int
	var peekErr error

	resp := callWithResponseBody(t, original, func(_ *http.Request, resp *http.Response, err error) (*http.Response, error) {
		var peeked []byte
		peeked, peekErr = PeekResponseBody(resp, 100)
		peekedLen = len(peeked)
		return resp, err
	})

	if peekedLen != 100 || !errors.Is(peekErr, ErrPeekLimitExceeded) {
		t.Fatalf("hook peeked %d bytes with %v, want 100 bytes and ErrPeekLimitExceeded", peekedLen, peekErr)
	}
	if got := readAndClose(t, resp); got != body {
		t.Fatalf("caller read %d bytes, want the whole %d-byte body", len(got), len(body))
	}
	if got := original.closed.Load(); got != 1 {
		t.Fatalf("original body close count = %d, want 1", got)
	}
}
