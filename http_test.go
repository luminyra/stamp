package stamp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/textproto"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/stamp"
)

const testKey = `"8e03978e-40d5-43e8-bc93-6894a57f9324"`

func byTenant(r *http.Request) (string, error) { return "tenant " + r.Header.Get("X-Tenant"), nil }

// api is a handler behind the middleware that counts its runs.
type api struct {
	t testing.TB
	http.Handler
	s    *stamp.Stamper
	runs atomic.Int64
	mu   sync.Mutex
	errs []error
}

func newAPI(t testing.TB, store stamp.Store, cfg stamp.Config, hc stamp.HTTPConfig, h http.HandlerFunc) *api {
	a := &api{t: t, s: newStamper(t, store, cfg)}
	if hc.OnError == nil {
		hc.OnError = func(_ *http.Request, err error) {
			a.mu.Lock()
			defer a.mu.Unlock()
			a.errs = append(a.errs, err)
		}
	}
	a.Handler = a.s.Middleware(byTenant, hc)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.runs.Add(1)
		h(w, r)
	}))
	return a
}

func post(target, key, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	return r
}

func (a *api) do(r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	a.ServeHTTP(w, r)
	return w
}

// want sends r and checks the status and how often the handler has run.
func (a *api) want(r *http.Request, status int, runs int64) *httptest.ResponseRecorder {
	a.t.Helper()
	w := a.do(r)
	if w.Code != status || a.runs.Load() != runs {
		a.t.Fatalf("status %d after %d runs, want %d after %d: %s", w.Code, a.runs.Load(), status, runs, w.Body)
	}
	return w
}

func (a *api) wantErrors(targets ...error) {
	a.t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.errs) != len(targets) {
		a.t.Fatalf("reported %v, want %d errors", a.errs, len(targets))
	}
	for i, target := range targets {
		if !errors.Is(a.errs[i], target) {
			a.t.Fatalf("reported %v, want %v", a.errs[i], target)
		}
	}
	a.errs = nil
}

func problem(t testing.TB, w *httptest.ResponseRecorder) (p struct {
	Type, Title, Detail string
	Status              int
}) {
	t.Helper()
	if ct := w.Header().Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("content type %q", ct)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil || p.Status != w.Code || p.Title == "" || p.Detail == "" {
		t.Errorf("problem %s: %v", w.Body, err)
	}
	return p
}

func created(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	w.Header().Set("Location", "/orders/1")
	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, "ordered %s", body)
}

func TestMiddlewareReplay(t *testing.T) {
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength != 3 || r.Header.Get("Idempotency-Key") != testKey {
			t.Errorf("request %+v", r)
		}
		h := w.Header()
		h.Set("Set-Cookie", "session=secret")
		h.Set("Connection", "close, X-Hop")
		h.Set("X-Hop", "1")
		h.Set("Keep-Alive", "timeout=5")
		h.Set("Date", "Thu, 01 Jan 1970 00:00:00 GMT")
		h.Set("Content-Length", "11")
		h.Add("Vary", "Accept")
		h["x-raw"] = []string{"kept"}
		created(w, r)
		h.Set("X-Late", "not sent")
	})
	outer := func(id string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		w.Header().Set("X-Request-Id", id)
		w.Header().Set("Vary", "Origin")
		a.ServeHTTP(w, post("/orders", testKey, "tea"))
		return w
	}
	first, retry := outer("1"), outer("2")
	if a.runs.Load() != 1 {
		t.Fatalf("%d runs", a.runs.Load())
	}
	for i, w := range []*httptest.ResponseRecorder{first, retry} {
		res := w.Result()
		body, _ := io.ReadAll(res.Body)
		h := res.Header
		if res.StatusCode != 201 || string(body) != "ordered tea" || h.Get("Location") != "/orders/1" || h.Get("Content-Length") != "11" {
			t.Errorf("response %d: %d %v %s", i, res.StatusCode, h, body)
		}
		if h.Get("X-Request-Id") != fmt.Sprint(i+1) || fmt.Sprint(h["Vary"]) != "[Origin Accept]" || h["x-raw"][0] != "kept" || h.Get("X-Late") != "" {
			t.Errorf("response %d: headers %v", i, h)
		}
	}
	if h := first.Header(); h.Get("Set-Cookie") == "" || h.Get("X-Hop") == "" || h.Get(stamp.ReplayedHeader) != "" {
		t.Errorf("first headers %v", h)
	}
	h := retry.Header()
	for _, name := range []string{"Set-Cookie", "Connection", "X-Hop", "Keep-Alive", "Date"} {
		if h.Get(name) != "" {
			t.Errorf("replayed %s", name)
		}
	}
	if h.Get(stamp.ReplayedHeader) != "true" {
		t.Error("replay is not marked")
	}
}

func TestMiddlewareKey(t *testing.T) {
	const docs = "https://developer.example.com/idempotency"
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{Docs: docs}, created)
	for name, r := range map[string]*http.Request{
		"missing": post("/", "", ""),
		"bare":    post("/", "abc", ""),
		"empty":   post("/", `""`, ""),
	} {
		w := a.want(r, 400, 0)
		if p := problem(t, w); p.Type != docs || !strings.Contains(p.Title, "Idempotency-Key is m") {
			t.Errorf("%s: %+v", name, p)
		}
		if l := w.Header().Get("Link"); l != "<"+docs+`>; rel="describedby"; type="text/html"` {
			t.Errorf("%s: link %q", name, l)
		}
	}
	twice := post("/", `"a"`, "")
	twice.Header.Add("Idempotency-Key", `"a"`)
	a.want(twice, 400, 0)
	// Other methods need no key and are not remembered.
	for i := range int64(2) {
		r := post("/", testKey, "")
		r.Method = http.MethodPut
		a.want(r, 201, i+1)
	}

	a = newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{Optional: true, AllowBareKeys: true, Methods: []string{"DELETE"}}, created)
	del := func(key string) *http.Request {
		r := post("/", key, "")
		r.Method = http.MethodDelete
		return r
	}
	a.want(del(""), 201, 1)
	a.want(del(""), 201, 2)
	a.want(del("abc"), 201, 3)
	a.want(del(`"abc"`), 201, 3)
	if p := problem(t, a.want(del("a,b"), 400, 3)); p.Type != "" {
		t.Errorf("type %q without documentation", p.Type)
	}
}

func TestMiddlewareMismatch(t *testing.T) {
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{Methods: []string{"POST", "PATCH"}}, created)
	base := func() *http.Request { return post("/orders?x=1", testKey, "tea") }
	a.want(base(), 201, 1)
	for name, r := range map[string]*http.Request{
		"body":  post("/orders?x=1", testKey, "milk"),
		"path":  post("/refunds?x=1", testKey, "tea"),
		"query": post("/orders?x=2", testKey, "tea"),
	} {
		if p := problem(t, a.want(r, 422, 1)); p.Title != "Idempotency-Key is already used" {
			t.Errorf("%s: %+v", name, p)
		}
	}
	r := base()
	r.Method = http.MethodPatch
	a.want(r, 422, 1)
	for _, name := range []string{"Content-Type", "Content-Encoding"} {
		r := base()
		r.Header.Set(name, "other")
		a.want(r, 422, 1)
	}
	// Another tenant's key is another key.
	r = base()
	r.Header.Set("X-Tenant", "b")
	if w := a.want(r, 201, 2); w.Header().Get(stamp.ReplayedHeader) != "" {
		t.Error("replayed the response of another tenant")
	}
	// A request that a client built has no request target.
	r = base()
	r.RequestURI, r.Body = "", nil
	a.want(r, 422, 2)
}

func TestMiddlewareScope(t *testing.T) {
	s := newStamper(t, nil, stamp.Config{})
	failure := errors.New("no session")
	for name, tt := range map[string]struct {
		scope func(*http.Request) (string, error)
		want  error
	}{
		"empty": {func(*http.Request) (string, error) { return "", nil }, stamp.ErrInvalid},
		"error": {func(*http.Request) (string, error) { return "a", failure }, failure},
	} {
		var got error
		h := s.Middleware(tt.scope, stamp.HTTPConfig{OnError: func(_ *http.Request, err error) { got = err }})(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Errorf("%s: the handler ran", name)
		}))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, post("/", testKey, ""))
		if w.Code != 500 || !errors.Is(got, tt.want) || strings.Contains(w.Body.String(), "session") {
			t.Errorf("%s: %d %s, %v", name, w.Code, w.Body, got)
		}
	}
	for name, fn := range map[string]func(){
		"nil scope":      func() { s.Middleware(nil, stamp.HTTPConfig{}) },
		"negative limit": func() { s.Middleware(byTenant, stamp.HTTPConfig{MaxBody: -1}) },
		"bad URL":        func() { s.Middleware(byTenant, stamp.HTTPConfig{Docs: "https://x/>; rel=evil"}) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			fn()
		}()
	}
}

type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestMiddlewareBody(t *testing.T) {
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{MaxBody: 5}, created)
	a.want(post("/", testKey, "12345"), 201, 1)
	problem(t, a.want(post("/", testKey, "123456"), 413, 1))
	r := post("/", testKey, "")
	r.Body = io.NopCloser(brokenReader{})
	problem(t, a.want(r, 400, 1))
}

func TestMiddlewareStatuses(t *testing.T) {
	for status, kept := range map[int]bool{
		200: true, 201: true, 202: true, 204: true, 303: true, 400: true, 402: true, 404: true, 410: true, 422: true,
		401: false, 403: false, 408: false, 409: false, 421: false, 423: false, 424: false, 425: false, 429: false,
		500: false, 502: false, 503: false, 504: false,
	} {
		a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			if _, err := io.WriteString(w, "x"); (err != nil) != (status == 204) {
				t.Errorf("%d: write: %v", status, err)
			}
		})
		a.want(post("/", testKey, ""), status, 1)
		runs := int64(2)
		if kept {
			runs = 1
		}
		w := a.want(post("/", testKey, ""), status, runs)
		if (w.Header().Get(stamp.ReplayedHeader) != "") != kept {
			t.Errorf("%d: replayed %v", status, !kept)
		}
	}
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{Keep: func(status int) bool { return status == 500 }}, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(500)
	})
	a.want(post("/", testKey, ""), 500, 1)
	a.want(post("/", testKey, ""), 500, 1)
	// A handler that writes nothing answers 200.
	a = newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(http.ResponseWriter, *http.Request) {})
	a.want(post("/", testKey, ""), 200, 1)
	a.want(post("/", testKey, ""), 200, 1)
}

func TestMiddlewareInProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(10 * time.Second)
			created(w, r)
		})
		go a.do(post("/", testKey, "tea"))
		synctest.Wait()
		w := a.want(post("/", testKey, "tea"), 409, 1)
		if p := problem(t, w); p.Title != "A request is outstanding for this Idempotency-Key" || w.Header().Get("Retry-After") != "1" {
			t.Errorf("%+v, Retry-After %q", p, w.Header().Get("Retry-After"))
		}
		time.Sleep(11 * time.Second)
		a.want(post("/", testKey, "tea"), 201, 1)
	})
}

func TestMiddlewareLargeResponse(t *testing.T) {
	a := newAPI(t, nil, stamp.Config{MaxResult: 200}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/headers" {
			w.Header().Set("X-Long", strings.Repeat("h", 200))
		}
		if r.URL.Path == "/failure" {
			w.WriteHeader(500)
		}
		for range 5 {
			_, _ = io.WriteString(w, strings.Repeat("b", 30))
		}
		if r.URL.Path != "/headers" {
			_, _ = io.WriteString(w, strings.Repeat("b", 100))
		}
	})
	w := a.want(post("/body", testKey, ""), 200, 1)
	if w.Body.Len() != 250 {
		t.Fatalf("body of %d bytes", w.Body.Len())
	}
	problem(t, a.want(post("/body", testKey, ""), 410, 1))
	a.want(post("/headers", `"h"`, ""), 200, 2)
	a.want(post("/headers", `"h"`, ""), 410, 2)
	a.want(post("/failure", `"f"`, ""), 500, 3)
	a.want(post("/failure", `"f"`, ""), 500, 4)
}

// A panic may have come after the work, so the key stays claimed.
func TestMiddlewarePanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
			if !stamp.Recovered(r.Context()) {
				_, _ = io.WriteString(w, "half")
				panic(http.ErrAbortHandler)
			}
			_, _ = io.WriteString(w, "recovered")
		})
		func() {
			defer func() {
				if r := recover(); r != http.ErrAbortHandler {
					t.Errorf("panic %v", r)
				}
			}()
			a.do(post("/", testKey, ""))
		}()
		a.want(post("/", testKey, ""), 409, 1)
		time.Sleep(stamp.DefaultLease)
		if w := a.want(post("/", testKey, ""), 200, 2); w.Body.String() != "recovered" {
			t.Errorf("body %q", w.Body)
		}
	})
}

func TestMiddlewareLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newAPI(t, nil, stamp.Config{Lease: time.Second}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
			if stamp.Recovered(r.Context()) {
				_, _ = io.WriteString(w, "recovered")
				return
			}
			<-r.Context().Done()
			if r.URL.Path == "/slow" {
				time.Sleep(time.Second)
				_, _ = io.WriteString(w, "stale")
			}
		})
		// A handler that gives up without a response has not succeeded.
		problem(t, a.want(post("/", testKey, ""), 503, 1))
		a.wantErrors(stamp.ErrLost)
		if w := a.want(post("/", testKey, ""), 200, 2); w.Body.String() != "recovered" {
			t.Errorf("body %q", w.Body)
		}
		// One that answers after a retry took over gets the retry's result.
		var stale *httptest.ResponseRecorder
		done := make(chan struct{})
		go func() {
			defer close(done)
			stale = a.do(post("/slow", `"slow"`, ""))
		}()
		time.Sleep(1500 * time.Millisecond)
		a.want(post("/slow", `"slow"`, ""), 200, 4)
		<-done
		if stale.Code != 409 {
			t.Errorf("stale response %d %s", stale.Code, stale.Body)
		}
		a.wantErrors(stamp.ErrLost)
		if w := a.want(post("/slow", `"slow"`, ""), 200, 4); w.Body.String() != "recovered" {
			t.Errorf("body %q", w.Body)
		}
	})
}

func TestMiddlewareStoreErrors(t *testing.T) {
	down := errors.New("dial tcp 10.0.0.1: refused")
	f := &faulty{Store: newMemory(t, 10), claim: down}
	a := newAPI(t, f, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fail" {
			w.WriteHeader(500)
		}
	})
	w := a.want(post("/", testKey, ""), 503, 0)
	if problem(t, w); strings.Contains(w.Body.String(), "10.0.0.1") {
		t.Errorf("leaked %s", w.Body)
	}
	a.wantErrors(down)
	// The work is done, so the client gets its response.
	f.claim, f.complete, f.release = nil, down, down
	a.want(post("/", testKey, ""), 200, 1)
	a.wantErrors(stamp.ErrUnrecorded)
	a.want(post("/fail", `"f"`, ""), 500, 2)
	a.wantErrors(down)
}

// What Do recorded is not a response.
func TestMiddlewareForeignRecord(t *testing.T) {
	f := &replaying{}
	a := newAPI(t, f, stamp.Config{}, stamp.HTTPConfig{}, created)
	for _, data := range []string{"", "\x02{}", "\x01\x00\x00\x00\xff{}", "\x01\x00\x00\x00\x02{}"} {
		f.data = []byte(data)
		a.want(post("/", testKey, ""), 410, 0)
	}
}

// replaying is a store in which every key has completed with data.
type replaying struct {
	stamp.Store
	data []byte
}

func (f *replaying) Claim(_ context.Context, req stamp.Request, _ string, _, _ time.Duration) (stamp.Record, error) {
	return stamp.Record{Fingerprint: req.Fingerprint, State: stamp.Completed, Result: f.data}, nil
}

func TestMiddlewareDefaultLog(t *testing.T) {
	var log bytes.Buffer
	old := slog.Default()
	defer slog.SetDefault(old)
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	s := newStamper(t, &faulty{claim: errors.New("down")}, stamp.Config{})
	s.Middleware(byTenant, stamp.HTTPConfig{})(http.NotFoundHandler()).ServeHTTP(httptest.NewRecorder(), post("/p?token=secret", testKey, ""))
	if got := log.String(); !strings.Contains(got, "down") || !strings.Contains(got, "path=/p ") || strings.Contains(got, "8e03978e") || strings.Contains(got, "secret") {
		t.Errorf("log %q", got)
	}
}

func TestMiddlewareInvalidStatus(t *testing.T) {
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(0) })
	defer func() {
		if recover() == nil {
			t.Error("no panic")
		}
	}()
	a.do(post("/", testKey, ""))
}

// The tests below need a real connection.

func serve(t *testing.T, a *api) func(ctx context.Context, path string) (*http.Response, error) {
	srv := httptest.NewServer(a)
	t.Cleanup(srv.Close)
	return func(ctx context.Context, path string) (*http.Response, error) {
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+path, strings.NewReader("tea"))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Idempotency-Key", testKey)
		return srv.Client().Do(r)
	}
}

func TestServerStreaming(t *testing.T) {
	proceed := make(chan struct{})
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Trailer", "X-Sum")
		w.Header().Set("X-Head", "1")
		w.(http.Flusher).Flush()
		w.WriteHeader(500) // too late, as with net/http
		_, _ = io.WriteString(w, "one\n")
		rc := http.NewResponseController(w)
		if err := errors.Join(rc.Flush(), rc.SetWriteDeadline(time.Now().Add(time.Minute))); err != nil {
			t.Error(err)
		}
		<-proceed
		_, _ = io.WriteString(w, "two\n")
		w.Header().Set("X-Sum", "2")
		w.Header().Set(http.TrailerPrefix+"X-More", "3")
	})
	send := serve(t, a)
	res, err := send(t.Context(), "/")
	if err != nil {
		t.Fatal(err)
	}
	body := bufio.NewReader(res.Body)
	if line, err := body.ReadString('\n'); line != "one\n" || err != nil {
		t.Fatalf("%q, %v before the handler ends", line, err)
	}
	close(proceed)
	rest, err := io.ReadAll(body)
	res.Body.Close()
	if string(rest) != "two\n" || err != nil || res.StatusCode != 200 || res.Trailer.Get("X-Sum") != "2" || res.Trailer.Get("X-More") != "3" {
		t.Fatalf("%q, %v, %d, trailer %v", rest, err, res.StatusCode, res.Trailer)
	}
	// The record is written after the last byte, so a quick retry may meet
	// a request in progress.
	for {
		res, err = send(t.Context(), "/")
		if err != nil {
			t.Fatal(err)
		}
		all, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode == 409 {
			continue
		}
		if string(all) != "one\ntwo\n" || res.Header.Get("X-Head") != "1" || res.Header.Get("Idempotent-Replayed") != "true" || len(res.Trailer) != 0 || a.runs.Load() != 1 {
			t.Fatalf("replay %q %v", all, res.Header)
		}
		break
	}
}

func TestServerHijack(t *testing.T) {
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		if _, err := w.Write(nil); err != http.ErrHijacked {
			t.Errorf("write: %v", err)
		}
		if err := http.NewResponseController(w).Flush(); err != http.ErrHijacked {
			t.Errorf("flush: %v", err)
		}
		_, _ = rw.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nhi")
		_ = rw.Flush()
	})
	send := serve(t, a)
	for _, want := range []int{200, 410} {
		var res *http.Response
		for res == nil || res.StatusCode == 409 {
			var err error
			if res, err = send(t.Context(), "/"); err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
		}
		if res.StatusCode != want || a.runs.Load() != 1 {
			t.Fatalf("status %d after %d runs, want %d", res.StatusCode, a.runs.Load(), want)
		}
	}
	// A connection that cannot be hijacked leaves the response as it was.
	a = newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, _ *http.Request) {
		if _, _, err := http.NewResponseController(w).Hijack(); err == nil {
			t.Error("hijacked a recorder")
		}
		w.WriteHeader(http.StatusSwitchingProtocols)
	})
	a.want(post("/", testKey, ""), 101, 1)
	a.want(post("/", testKey, ""), 410, 1)
}

func TestServerInformational(t *testing.T) {
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Link", "</style.css>; rel=preload")
		w.WriteHeader(http.StatusEarlyHints)
		w.Header().Del("Link")
		w.WriteHeader(http.StatusNoContent)
	})
	send := serve(t, a)
	var hints int
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{Got1xxResponse: func(code int, h textproto.MIMEHeader) error {
		if code == 103 && h.Get("Link") != "" {
			hints++
		}
		return nil
	}})
	for i := range 2 {
		res, err := send(ctx, "/")
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 204 || hints != 1 || res.Header.Get("Link") != "" {
			t.Fatalf("response %d: %d %v after %d hints", i, res.StatusCode, res.Header, hints)
		}
	}
}

// A client that goes away gets the result when it comes back.
func TestServerDisconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	gone := make(chan struct{})
	finished := make(chan struct{})
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		cancel()
		<-gone
		time.Sleep(20 * time.Millisecond)
		if err := r.Context().Err(); err != nil {
			t.Errorf("context: %v", err)
		}
		created(w, r)
	})
	send := serve(t, a)
	if _, err := send(ctx, "/"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(gone)
	<-finished
	for {
		res, err := send(t.Context(), "/")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode == 409 {
			continue
		}
		if string(body) != "ordered tea" || a.runs.Load() != 1 {
			t.Fatalf("%d %s after %d runs", res.StatusCode, body, a.runs.Load())
		}
		return
	}
}

// Many identical requests at once: one runs, and all end up with its response.
func TestServerConcurrent(t *testing.T) {
	a := newAPI(t, nil, stamp.Config{}, stamp.HTTPConfig{}, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(10 * time.Millisecond)
		created(w, r)
	})
	send := serve(t, a)
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for {
				res, err := send(t.Context(), "/")
				if err != nil {
					t.Error(err)
					return
				}
				body, _ := io.ReadAll(res.Body)
				res.Body.Close()
				if res.StatusCode == 409 {
					time.Sleep(time.Millisecond)
					continue
				}
				if res.StatusCode != 201 || string(body) != "ordered tea" {
					t.Errorf("%d %s", res.StatusCode, body)
				}
				return
			}
		})
	}
	wg.Wait()
	if a.runs.Load() != 1 {
		t.Errorf("%d runs", a.runs.Load())
	}
}
