package stamp

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// KeyHeader is the request header field that carries the key.
	KeyHeader = "Idempotency-Key"
	// ReplayedHeader is the response header field that marks a replayed
	// response, with the value "true".
	ReplayedHeader = "Idempotent-Replayed"
	// DefaultMaxBody is the default of [HTTPConfig].MaxBody.
	DefaultMaxBody = 1 << 20
)

// HTTPConfig configures [Stamper.Middleware]. The zero value follows the
// IETF draft.
type HTTPConfig struct {
	// Methods are the methods that need a key, POST and PATCH when empty.
	// Requests with other methods pass through unchanged.
	Methods []string
	// Optional lets a request without a key through, to run as if there were
	// no middleware. Otherwise it is refused with status 400.
	Optional bool
	// AllowBareKeys also accepts a key without the quotes that the draft
	// requires, as many existing clients send it. Quoted or not, the same key
	// is the same.
	AllowBareKeys bool
	// MaxBody is the largest request body in bytes, [DefaultMaxBody] when
	// zero. The middleware reads the whole body to take its fingerprint, and
	// refuses a larger one with status 413.
	MaxBody int64
	// Keep decides by its status whether a response is recorded and
	// replayed, [KeepStatus] when nil. Any other response releases the key,
	// so that a retry runs the handler again.
	Keep func(status int) bool
	// Docs is the URL of the page that documents how the API uses keys. If
	// set, refusals link to it.
	Docs string
	// OnError is told of the errors that the client does not see in full:
	// those of the store and of the scope function. It may be called
	// concurrently. When nil, they are logged with slog.Default.
	OnError func(r *http.Request, err error)
}

// KeepStatus is the default of [HTTPConfig].Keep. It keeps every final
// status except those that a retry of the same request may change: 401, 403,
// 408, 409, 421, 423, 424, 425, 429 and all of 5xx.
func KeepStatus(status int) bool {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout, http.StatusConflict,
		http.StatusMisdirectedRequest, http.StatusLocked, http.StatusFailedDependency, http.StatusTooEarly,
		http.StatusTooManyRequests:
		return false
	}
	return status < 500
}

// Middleware makes the handlers that it wraps take effect once for each
// Idempotency-Key header, as described in
// draft-ietf-httpapi-idempotency-key-header-09. A retry gets the recorded
// response with the header Idempotent-Replayed: true.
//
// The function scope returns the caller of an authenticated request, such as
// its tenant or account; see [Request].Scope. Put authentication outside
// this middleware, since a replay does not reach the handler. An error or an
// empty scope fails the request with status 500. Middleware panics if scope
// is nil or cfg is invalid.
//
// The fingerprint covers the method, the request target with its query, the
// Content-Type and Content-Encoding headers and the body.
//
// Refusals are application/problem+json documents: 400 for a missing or
// malformed key, 422 for a key used with another request, 409 with
// Retry-After while the first request is being processed, 410 if the
// request completed but its response was not kept, 413 for a body above
// MaxBody and 503 if the key cannot be claimed. The handler does not run for
// any of them. It has run for the 409 that a request gets whose lease expired
// and whose key a retry took over, and for the 503 of a handler that gave up
// at the end of its lease without a response.
//
// A response is recorded with its status, its body and the headers that the
// handler set, except Set-Cookie, Date and the hop-by-hop headers. It is
// recorded before it is sent. Once the handler flushes, the response goes to
// the client as it is written, and is recorded at the end. A response larger
// than Config.MaxResult, or whose connection was hijacked or upgraded, is
// not kept: retries get status 410. Trailers are sent but not recorded.
//
// The context of the handler does not end when the client disconnects, so
// that the work is finished and recorded for the retry. It ends with the
// lease; a handler that then returns without a response is treated as a
// crash, as is one that panics. [Recovered] tells the next one.
func (s *Stamper) Middleware(scope func(*http.Request) (string, error), cfg HTTPConfig) func(http.Handler) http.Handler {
	if scope == nil {
		panic("stamp: nil scope function")
	}
	if cfg.MaxBody < 0 {
		panic("stamp: negative body limit")
	}
	if _, err := url.Parse(cfg.Docs); err != nil || strings.ContainsAny(cfg.Docs, "<> ") {
		panic("stamp: invalid documentation URL")
	}
	cfg.MaxBody = cmp.Or(cfg.MaxBody, DefaultMaxBody)
	cfg.Methods = slices.Clone(cfg.Methods)
	if len(cfg.Methods) == 0 {
		cfg.Methods = []string{http.MethodPost, http.MethodPatch}
	}
	if cfg.Keep == nil {
		cfg.Keep = KeepStatus
	}
	if cfg.OnError == nil {
		cfg.OnError = func(r *http.Request, err error) {
			slog.Default().ErrorContext(r.Context(), "idempotency failed", "method", r.Method, "path", r.URL.Path, "error", err)
		}
	}
	return func(next http.Handler) http.Handler {
		return &handler{s: s, scope: scope, cfg: cfg, next: next}
	}
}

type handler struct {
	s     *Stamper
	scope func(*http.Request) (string, error)
	cfg   HTTPConfig
	next  http.Handler
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	values := r.Header[KeyHeader]
	if !slices.Contains(h.cfg.Methods, r.Method) || h.cfg.Optional && len(values) == 0 {
		h.next.ServeHTTP(w, r)
		return
	}
	if len(values) == 0 {
		h.refuse(w, http.StatusBadRequest, "Idempotency-Key is missing",
			"This operation requires an Idempotency-Key header with a unique value for each intended request.")
		return
	}
	key, err := "", error(errMultipleKeys)
	if len(values) == 1 {
		key, err = parseKey(values[0], h.cfg.AllowBareKeys)
	}
	if err != nil {
		h.refuse(w, http.StatusBadRequest, "Idempotency-Key is malformed", "The Idempotency-Key header "+err.Error()+".")
		return
	}
	scope, err := h.scope(r)
	if err == nil {
		err = checkName("scope", scope)
	}
	if err != nil {
		h.cfg.OnError(r, fmt.Errorf("stamp: scope of the request: %w", err))
		h.refuse(w, http.StatusInternalServerError, http.StatusText(http.StatusInternalServerError),
			"The request was not processed.")
		return
	}
	var body []byte
	if r.Body != nil {
		body, err = io.ReadAll(http.MaxBytesReader(w, r.Body, h.cfg.MaxBody))
	}
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			h.refuse(w, http.StatusRequestEntityTooLarge, http.StatusText(http.StatusRequestEntityTooLarge),
				"The request body is larger than this operation accepts.")
			return
		}
		h.refuse(w, http.StatusBadRequest, http.StatusText(http.StatusBadRequest), "The request body could not be read.")
		return
	}
	target := cmp.Or(r.RequestURI, r.URL.RequestURI())
	req := Request{Scope: scope, Key: key, Fingerprint: FingerprintBytes([]byte("http"), []byte(r.Method), []byte(target),
		[]byte(strings.Join(r.Header["Content-Type"], ",")), []byte(strings.Join(r.Header["Content-Encoding"], ",")), body)}

	c, rec, err := h.s.begin(context.WithoutCancel(r.Context()), req)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if c == nil {
		status, header, data, err := decodeResponse(rec.Result)
		if err != nil {
			h.fail(w, r, err)
			return
		}
		maps.Copy(w.Header(), header)
		w.Header().Set(ReplayedHeader, "true")
		w.WriteHeader(status)
		if len(data) > 0 {
			_, _ = w.Write(data)
		}
		return
	}
	defer c.cancel()
	r = r.WithContext(c.ctx)
	r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
	h.run(w, r, c)
}

// run runs the handler under claim c. If the handler panics, the claim stays
// until its lease expires.
func (h *handler) run(w http.ResponseWriter, r *http.Request, c *claim) {
	rec := newRecorder(w, h.s.cfg.MaxResult)
	h.next.ServeHTTP(rec, r)
	if rec.status == 0 && !rec.hijacked && c.ctx.Err() != nil {
		// The handler gave up without saying so; the empty response with
		// status 200 that net/http would send is not its result.
		h.fail(w, r, fmt.Errorf("stamp: handler returned without a response: %w", context.Cause(c.ctx)))
		return
	}
	if rec.status == 0 && !rec.hijacked {
		rec.WriteHeader(http.StatusOK)
	}
	var err error
	if rec.hijacked || h.cfg.Keep(rec.status) {
		if err = c.complete(rec.result()); err != nil {
			err = fmt.Errorf("%w: %w", ErrUnrecorded, err)
		}
	} else {
		err = c.release()
	}
	if err != nil {
		h.cfg.OnError(r, err)
	}
	if errors.Is(err, ErrLost) && !rec.live {
		// Another request runs in place of this one. Its response is the one
		// that retries will get, so this client should get it, too.
		h.fail(w, r, &InProgressError{RetryAfter: retryHint})
		return
	}
	rec.finish()
}

// fail answers a request whose handler did not run or gave no response.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ErrMismatch):
		h.refuse(w, http.StatusUnprocessableEntity, "Idempotency-Key is already used",
			"This Idempotency-Key was used with a different request. Use a new key for a new request.")
	case errors.Is(err, ErrInProgress):
		var wait time.Duration
		if e, ok := errors.AsType[*InProgressError](err); ok {
			wait = e.RetryAfter
		}
		seconds := max(1, (wait+time.Second-1)/time.Second)
		w.Header().Set("Retry-After", strconv.FormatInt(int64(seconds), 10))
		h.refuse(w, http.StatusConflict, "A request is outstanding for this Idempotency-Key",
			"A request with the same Idempotency-Key is being processed. Send it again later.")
	case errors.Is(err, ErrNoResult):
		h.refuse(w, http.StatusGone, "The response for this Idempotency-Key is not available",
			"The request with this Idempotency-Key was completed, but its response cannot be sent again.")
	default:
		h.cfg.OnError(r, err)
		h.refuse(w, http.StatusServiceUnavailable, http.StatusText(http.StatusServiceUnavailable),
			"The request could not be processed. Send it again later with the same Idempotency-Key.")
	}
}

// refuse writes a problem document as RFC 9457 describes.
func (h *handler) refuse(w http.ResponseWriter, status int, title, detail string) {
	body, _ := json.Marshal(struct { // strings always encode
		Type   string `json:"type,omitempty"`
		Title  string `json:"title"`
		Status int    `json:"status"`
		Detail string `json:"detail"`
	}{h.cfg.Docs, title, status, detail})
	if h.cfg.Docs != "" {
		w.Header().Add("Link", "<"+h.cfg.Docs+`>; rel="describedby"; type="text/html"`)
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("Content-Language", "en")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// recorder is the ResponseWriter of a handler. It holds the response back
// until finish, or until it goes live: when it is flushed or outgrows the
// limit, it is passed on as it is written.
type recorder struct {
	w      http.ResponseWriter
	before http.Header // the headers that were set outside the handler
	header http.Header // the headers that the handler sees
	sent   http.Header // header when the status was written
	status int
	body   []byte
	limit  int

	live     bool // the response is being passed on
	dropped  bool // the response cannot be recorded
	hijacked bool
}

func newRecorder(w http.ResponseWriter, limit int) *recorder {
	header := http.Header{}
	maps.Copy(header, w.Header().Clone())
	return &recorder{w: w, before: w.Header().Clone(), header: header, limit: limit}
}

// Header implements http.ResponseWriter.
func (rec *recorder) Header() http.Header { return rec.header }

// WriteHeader implements http.ResponseWriter.
func (rec *recorder) WriteHeader(status int) {
	if status < 100 || status > 999 {
		panic(fmt.Sprintf("stamp: invalid status code %d", status)) // as net/http does
	}
	if rec.status != 0 || rec.hijacked {
		return
	}
	if status < 200 && status != http.StatusSwitchingProtocols {
		replaceHeader(rec.w.Header(), rec.header)
		rec.w.WriteHeader(status)
		return
	}
	rec.status, rec.sent = status, rec.header.Clone()
	if status == http.StatusSwitchingProtocols {
		rec.dropped = true
		rec.goLive()
	}
}

// Write implements http.ResponseWriter.
func (rec *recorder) Write(p []byte) (int, error) {
	if rec.hijacked {
		return 0, http.ErrHijacked
	}
	if rec.status == 0 {
		rec.WriteHeader(http.StatusOK)
	}
	if !bodyAllowed(rec.status) {
		return 0, http.ErrBodyNotAllowed
	}
	if !rec.dropped && len(rec.body)+len(p) > rec.limit {
		rec.goLive()
		rec.dropped, rec.body = true, nil
	}
	if !rec.dropped {
		rec.body = append(rec.body, p...)
	}
	if rec.live {
		return rec.w.Write(p)
	}
	return len(p), nil
}

// goLive passes on what was held back.
func (rec *recorder) goLive() {
	if rec.live {
		return
	}
	rec.live = true
	replaceHeader(rec.w.Header(), rec.sent)
	rec.w.WriteHeader(rec.status)
	if len(rec.body) > 0 {
		_, _ = rec.w.Write(rec.body)
	}
}

// FlushError sends what was written so far, for http.ResponseController.
func (rec *recorder) FlushError() error {
	if rec.hijacked {
		return http.ErrHijacked
	}
	if rec.status == 0 {
		rec.WriteHeader(http.StatusOK)
	}
	rec.goLive()
	return http.NewResponseController(rec.w).Flush()
}

// Flush implements http.Flusher.
func (rec *recorder) Flush() { _ = rec.FlushError() }

// Hijack implements http.Hijacker.
func (rec *recorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(rec.w).Hijack()
	if err == nil {
		rec.hijacked, rec.live, rec.dropped, rec.body = true, true, true, nil
	}
	return conn, rw, err
}

// Unwrap gives http.ResponseController the deadlines of the connection.
func (rec *recorder) Unwrap() http.ResponseWriter { return rec.w }

// finish sends what is still held back, and the trailers.
func (rec *recorder) finish() {
	if rec.hijacked {
		return
	}
	rec.goLive()
	// Header fields set after the status count only as trailers.
	maps.Copy(rec.w.Header(), rec.header)
}

// result encodes the response for the store.
func (rec *recorder) result() Result {
	if rec.dropped {
		return Result{Omitted: true}
	}
	data := encodeResponse(rec.status, storedHeader(rec.before, rec.sent, len(rec.body)), rec.body)
	if len(data) > rec.limit {
		return Result{Omitted: true}
	}
	return Result{Data: data}
}

func replaceHeader(dst, src http.Header) {
	clear(dst)
	maps.Copy(dst, src)
}

func bodyAllowed(status int) bool {
	return status >= 200 && status != http.StatusNoContent && status != http.StatusNotModified
}

// neverStored are the headers that belong to one response or connection.
var neverStored = []string{
	"Set-Cookie", "Set-Cookie2", "Date", ReplayedHeader,
	"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authentication-Info", "Proxy-Connection",
	"Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

// storedHeader returns the headers of a response that a replay sets: those
// that the handler set or changed, without the ones in neverStored, those
// that Connection names, and trailers.
func storedHeader(before, sent http.Header, size int) http.Header {
	drop := slices.Clone(neverStored)
	for _, name := range []string{"Connection", "Trailer"} {
		for _, v := range sent[name] {
			for f := range strings.SplitSeq(v, ",") {
				drop = append(drop, textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(f)))
			}
		}
	}
	out := http.Header{}
	for name, values := range sent {
		canonical := textproto.CanonicalMIMEHeaderKey(name)
		if slices.Contains(drop, canonical) || strings.HasPrefix(canonical, http.TrailerPrefix) {
			continue
		}
		if old, ok := before[name]; ok && slices.Equal(old, values) {
			continue
		}
		if canonical == "Content-Length" && !slices.Equal(values, []string{strconv.Itoa(size)}) {
			continue
		}
		out[name] = slices.Clone(values)
	}
	return out
}

// A response is stored as a version byte, the length of its head as four
// bytes, the head as JSON, and the body.
const responseVersion = 1

type responseHead struct {
	Status int         `json:"status"`
	Header http.Header `json:"header,omitempty"`
}

func encodeResponse(status int, header http.Header, body []byte) []byte {
	head, _ := json.Marshal(responseHead{status, header}) // strings always encode
	out := make([]byte, 0, 5+len(head)+len(body))
	out = append(out, responseVersion)
	out = binary.BigEndian.AppendUint32(out, uint32(len(head)))
	return append(append(out, head...), body...)
}

func decodeResponse(data []byte) (int, http.Header, []byte, error) {
	bad := fmt.Errorf("%w: it is not a response", ErrNoResult)
	if len(data) < 5 || data[0] != responseVersion {
		return 0, nil, nil, bad
	}
	size := uint64(binary.BigEndian.Uint32(data[1:]))
	rest := data[5:]
	if size > uint64(len(rest)) {
		return 0, nil, nil, bad
	}
	var head responseHead
	if json.Unmarshal(rest[:size], &head) != nil || head.Status < 200 || head.Status > 999 {
		return 0, nil, nil, bad
	}
	return head.Status, head.Header, rest[size:], nil
}
