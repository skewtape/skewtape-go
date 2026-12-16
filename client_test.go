package skewtape

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/skewtape/skewtape-go/generated"
)

const (
	rateLimitedBody = `{"error":{"code":"rate_limited","message":"Slow down.","docs_url":"https://docs.skewtape.com/errors#rate_limited","request_id":"r1"}}`
	quotaBody       = `{"error":{"code":"quota_exceeded","message":"This month's quota is used.","docs_url":"https://docs.skewtape.com/errors#quota_exceeded","request_id":"r2","resets_at":"2026-12-01T00:00:00Z"}}`
	// unavailableBody is the API's 503 when it could not reach its database.
	unavailableBody = `{"error":{"code":"internal","message":"The API key could not be checked just now, so it was neither accepted nor refused. Send the request again after the Retry-After seconds.","docs_url":"https://docs.skewtape.com/errors#internal","request_id":"r3"}}`
)

// server answers each request with the next status of statuses (the last one
// repeats), with bodies[n] or else a rate_limited envelope, and records what
// it saw.
type server struct {
	mu       sync.Mutex
	statuses []int
	headers  map[int]http.Header
	bodies   map[int]string
	seen     []*http.Request
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	n := len(s.seen)
	s.seen = append(s.seen, r.Clone(context.Background()))
	status := s.statuses[min(n, len(s.statuses)-1)]
	h := s.headers[n]
	body, ok := s.bodies[n]
	s.mu.Unlock()
	for k, v := range h {
		w.Header()[k] = v
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if status == http.StatusOK {
		_, _ = w.Write([]byte(`{"data":[{"key":"kalshi","beta":false,"flags":[],"rights":[]}],"geoblock_policy":"embedded"}`))
		return
	}
	if !ok {
		body = rateLimitedBody
	}
	_, _ = w.Write([]byte(body))
}

func (s *server) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.seen)
}

// newTest returns a client of srv whose waits are recorded, not slept.
func newTest(t *testing.T, srv *server, opts ...Option) (*Client, *[]time.Duration) {
	t.Helper()
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	var waits []time.Duration
	sleep := func(ctx context.Context, d time.Duration) error {
		waits = append(waits, d)
		return ctx.Err()
	}
	opts = append([]Option{WithAPIKey("sk_test"), WithBaseURL(ts.URL + "/"), func(c *config) { c.sleep = sleep }}, opts...)
	c, err := New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c, &waits
}

func TestKeyAndUserAgent(t *testing.T) {
	srv := &server{statuses: []int{http.StatusOK}}
	c, _ := newTest(t, srv)
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.JSON200 == nil || len(resp.JSON200.Data) != 1 || resp.JSON200.Data[0].Key != "kalshi" {
		t.Fatalf("decoded %+v", resp.JSON200)
	}
	r := srv.seen[0]
	if got := r.Header.Get("X-API-Key"); got != "sk_test" {
		t.Fatalf("X-API-Key %q", got)
	}
	if got := r.Header.Get("User-Agent"); got != "skewtape-go/"+Version {
		t.Fatalf("User-Agent %q", got)
	}
	if r.URL.Path != "/v1/venues" {
		t.Fatalf("path %q: the base URL's trailing slash is dropped", r.URL.Path)
	}
}

func TestKeyFromTheEnvironment(t *testing.T) {
	t.Setenv(APIKeyEnv, "  sk_env  ")
	srv := &server{statuses: []int{http.StatusOK}}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	c, err := New(WithBaseURL(ts.URL))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListVenuesWithResponse(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := srv.seen[0].Header.Get("X-API-Key"); got != "sk_env" {
		t.Fatalf("X-API-Key %q", got)
	}

	t.Setenv(APIKeyEnv, "")
	if _, err := New(); !errors.Is(err, ErrNoAPIKey) {
		t.Fatalf("no key: %v", err)
	}
}

// TestACallsOwnKeyIsKept: a key one call sets (a request editor) is the
// one sent; the client's is the default.
func TestACallsOwnKeyIsKept(t *testing.T) {
	srv := &server{statuses: []int{http.StatusOK}}
	c, _ := newTest(t, srv)
	_, err := c.ListVenuesWithResponse(context.Background(), func(_ context.Context, req *http.Request) error {
		req.Header.Set("X-API-Key", "sk_other")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := srv.seen[0].Header.Get("X-API-Key"); got != "sk_other" {
		t.Fatalf("X-API-Key %q", got)
	}
}

// TestACanceledAttemptIsNotRetried: a request whose context ends during an
// attempt gets that attempt's answer back, not a retry or a wait.
func TestACanceledAttemptIsNotRetried(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := 0
	rt := &retryTransport{
		base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			n++
			cancel() // the caller gives up while the API answers 429
			return &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(rateLimitedBody)), Request: r}, nil
		}),
		max: 3, maxWait: time.Second,
		sleep: func(context.Context, time.Duration) error { t.Fatal("waited"); return nil },
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.skewtape.com/v1/venues", nil)
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || n != 1 {
		t.Fatalf("status %d after %d round trips", resp.StatusCode, n)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRetriesA429AfterRetryAfter(t *testing.T) {
	srv := &server{statuses: []int{http.StatusTooManyRequests, http.StatusOK},
		headers: map[int]http.Header{0: {"Retry-After": {"2"}}}}
	c, waits := newTest(t, srv)
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusOK || srv.count() != 2 {
		t.Fatalf("status %d after %d requests", resp.StatusCode(), srv.count())
	}
	if len(*waits) != 1 || (*waits)[0] != 2*time.Second {
		t.Fatalf("waits %v, want [2s]", *waits)
	}
}

// TestARateLimited429IsRetriedThenGivenUp: with no Retry-After, a second
// between tries, three retries, then the last answer, its envelope decoded.
func TestARateLimited429IsRetriedThenGivenUp(t *testing.T) {
	srv := &server{statuses: []int{http.StatusTooManyRequests}}
	c, waits := newTest(t, srv)
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusTooManyRequests || srv.count() != 4 {
		t.Fatalf("status %d after %d requests: three retries, then the last answer", resp.StatusCode(), srv.count())
	}
	want := []time.Duration{time.Second, time.Second, time.Second}
	if len(*waits) != 3 || (*waits)[0] != want[0] || (*waits)[1] != want[1] || (*waits)[2] != want[2] {
		t.Fatalf("waits %v, want %v", *waits, want)
	}
	if resp.JSON429 == nil || resp.JSON429.Error.Code != "rate_limited" {
		t.Fatalf("the last answer's envelope: %q", resp.Body)
	}
}

// TestAQuotaExceeded429IsNotRetried: the monthly quota does not come back
// before resets_at, so its 429 (no Retry-After) is one request, no wait, and
// its envelope is read whole.
func TestAQuotaExceeded429IsNotRetried(t *testing.T) {
	srv := &server{statuses: []int{http.StatusTooManyRequests, http.StatusOK}, bodies: map[int]string{0: quotaBody}}
	c, waits := newTest(t, srv)
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusTooManyRequests || srv.count() != 1 || len(*waits) != 0 {
		t.Fatalf("status %d after %d requests, waits %v", resp.StatusCode(), srv.count(), *waits)
	}
	if resp.JSON429 == nil || resp.JSON429.Error.Code != "quota_exceeded" || resp.JSON429.Error.ResetsAt == nil {
		t.Fatalf("the envelope: %q", resp.Body)
	}
}

// TestA429WithNoEnvelopeIsRetried: a proxy's 429 carries no error code.
func TestA429WithNoEnvelopeIsRetried(t *testing.T) {
	srv := &server{statuses: []int{http.StatusTooManyRequests, http.StatusOK},
		headers: map[int]http.Header{0: {"Retry-After": {"0.25"}}},
		bodies:  map[int]string{0: "<html>Too Many Requests</html>"}}
	c, waits := newTest(t, srv)
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusOK || srv.count() != 2 {
		t.Fatalf("status %d after %d requests", resp.StatusCode(), srv.count())
	}
	if len(*waits) != 1 || (*waits)[0] != 250*time.Millisecond {
		t.Fatalf("waits %v, want [250ms]", *waits)
	}
}

func TestRateLimited(t *testing.T) {
	big := `{"error":{"code":"quota_exceeded","message":"` + strings.Repeat("x", maxEnvelope) + `"}}`
	for body, want := range map[string]bool{
		rateLimitedBody:                          true,
		quotaBody:                                false,
		`{"error":{"code":"forbidden_plan"}}`:    false,
		`{"error":{"code":"a_code_from_later"}}`: false,
		`{"error":{"message":"no code"}}`:        true,
		`{"error":{"code":5}}`:                   true,
		`{"error":"text"}`:                       true,
		`[]`:                                     true,
		"Too Many Requests":                      true,
		"":                                       true,
		big:                                      true, // past maxEnvelope: not read as an envelope
	} {
		resp := &http.Response{Body: io.NopCloser(strings.NewReader(body))}
		if got := rateLimited(resp); got != want {
			t.Errorf("%.60q: %v, want %v", body, got, want)
		}
		again, err := io.ReadAll(resp.Body)
		if err != nil || string(again) != body {
			t.Errorf("%.60q: the body reads back as %.60q, %v", body, again, err)
		}
	}
}

func TestNoRetryOnOtherAnswers(t *testing.T) {
	for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusNotFound,
		http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout} {
		srv := &server{statuses: []int{status, http.StatusOK}}
		c, waits := newTest(t, srv)
		resp, err := c.ListVenuesWithResponse(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode() != status || srv.count() != 1 || len(*waits) != 0 {
			t.Fatalf("%d: status %d after %d requests, waits %v", status, resp.StatusCode(), srv.count(), *waits)
		}
	}
}

// TestA503IsRetriedAfterRetryAfter: the API answers 503 when it could not
// reach its database (a restart), the key neither accepted nor refused, so a
// GET is sent again after the Retry-After.
func TestA503IsRetriedAfterRetryAfter(t *testing.T) {
	five := http.Header{"Retry-After": {"5"}}
	srv := &server{statuses: []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable, http.StatusOK},
		headers: map[int]http.Header{0: five, 1: five},
		bodies:  map[int]string{0: unavailableBody, 1: unavailableBody}}
	c, waits := newTest(t, srv)
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusOK || srv.count() != 3 {
		t.Fatalf("status %d after %d requests", resp.StatusCode(), srv.count())
	}
	if len(*waits) != 2 || (*waits)[0] != 5*time.Second || (*waits)[1] != 5*time.Second {
		t.Fatalf("waits %v, want [5s 5s]", *waits)
	}
}

// TestA503IsRetriedThenGivenUp: three retries, then the last answer, its
// envelope decoded.
func TestA503IsRetriedThenGivenUp(t *testing.T) {
	srv := &server{statuses: []int{http.StatusServiceUnavailable},
		bodies: map[int]string{0: unavailableBody, 1: unavailableBody, 2: unavailableBody, 3: unavailableBody}}
	c, waits := newTest(t, srv)
	resp, err := c.ListMarketsWithResponse(context.Background(), &generated.ListMarketsParams{})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusServiceUnavailable || srv.count() != 4 {
		t.Fatalf("status %d after %d requests: three retries, then the last answer", resp.StatusCode(), srv.count())
	}
	if len(*waits) != 3 || (*waits)[0] != time.Second || (*waits)[2] != time.Second {
		t.Fatalf("waits %v, want a second each without Retry-After", *waits)
	}
	if resp.JSON503 == nil || resp.JSON503.Error.Code != "internal" {
		t.Fatalf("the last answer's envelope: %q", resp.Body)
	}
}

// TestA503WithNoEnvelopeIsRetried: a proxy's 503 carries no error code.
func TestA503WithNoEnvelopeIsRetried(t *testing.T) {
	srv := &server{statuses: []int{http.StatusServiceUnavailable, http.StatusOK},
		headers: map[int]http.Header{0: {"Retry-After": {"0.25"}}},
		bodies:  map[int]string{0: "<html>Service Unavailable</html>"}}
	c, waits := newTest(t, srv)
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusOK || srv.count() != 2 {
		t.Fatalf("status %d after %d requests", resp.StatusCode(), srv.count())
	}
	if len(*waits) != 1 || (*waits)[0] != 250*time.Millisecond {
		t.Fatalf("waits %v, want [250ms]", *waits)
	}
}

// Test429sAnd503sShareTheRetries: WithMaxRetries counts both.
func Test429sAnd503sShareTheRetries(t *testing.T) {
	srv := &server{statuses: []int{http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusOK},
		bodies: map[int]string{1: unavailableBody, 3: unavailableBody}}
	c, waits := newTest(t, srv)
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusServiceUnavailable || srv.count() != 4 || len(*waits) != 3 {
		t.Fatalf("status %d after %d requests, waits %v: three retries in all", resp.StatusCode(), srv.count(), *waits)
	}
}

// TestTheDownloadLinkPostIsNotRetriedOnA503: each link given is logged
// against the account, so the POST's 503 comes back at once.
func TestTheDownloadLinkPostIsNotRetriedOnA503(t *testing.T) {
	srv := &server{statuses: []int{http.StatusServiceUnavailable, http.StatusOK},
		headers: map[int]http.Header{0: {"Retry-After": {"5"}}},
		bodies:  map[int]string{0: unavailableBody}}
	c, waits := newTest(t, srv)
	resp, err := c.PostDownloadURLWithResponse(context.Background(), "skewtape-delta-2026-11", generated.PostDownloadURLJSONRequestBody{Path: "changes/markets.parquet"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusServiceUnavailable || srv.count() != 1 || len(*waits) != 0 {
		t.Fatalf("status %d after %d requests, waits %v", resp.StatusCode(), srv.count(), *waits)
	}
	if srv.seen[0].Method != http.MethodPost {
		t.Fatalf("method %s", srv.seen[0].Method)
	}
}

func TestARetryAfterLongerThanTheMaxIsNotWaited(t *testing.T) {
	srv := &server{statuses: []int{http.StatusTooManyRequests, http.StatusOK},
		headers: map[int]http.Header{0: {"Retry-After": {"120"}}}}
	c, waits := newTest(t, srv, WithMaxRetryWait(time.Minute))
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusTooManyRequests || srv.count() != 1 || len(*waits) != 0 {
		t.Fatalf("status %d after %d requests, waits %v", resp.StatusCode(), srv.count(), *waits)
	}
}

func TestNoRetriesWhenTheMaxIsZero(t *testing.T) {
	srv := &server{statuses: []int{http.StatusTooManyRequests, http.StatusOK}}
	c, _ := newTest(t, srv, WithMaxRetries(0))
	resp, err := c.ListVenuesWithResponse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != http.StatusTooManyRequests || srv.count() != 1 {
		t.Fatalf("status %d after %d requests", resp.StatusCode(), srv.count())
	}
}

// failing fails every round trip, as a closed connection would.
type failing struct{ n int }

func (f *failing) RoundTrip(*http.Request) (*http.Response, error) {
	f.n++
	return nil, errors.New("connection reset")
}

// TestNoResponseIsNotRetried: a request that gets no answer returns its
// error at once, as in the Python and TypeScript SDKs.
func TestNoResponseIsNotRetried(t *testing.T) {
	f := &failing{}
	var waits []time.Duration
	c, err := New(WithAPIKey("k"), WithBaseURL("http://api.invalid"), WithHTTPClient(&http.Client{Transport: f}),
		func(c *config) {
			c.sleep = func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }
		})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.ListVenuesWithResponse(context.Background())
	if err == nil || !strings.Contains(err.Error(), "connection reset") {
		t.Fatalf("err %v", err)
	}
	if f.n != 1 || len(waits) != 0 {
		t.Fatalf("%d round trips, waits %v", f.n, waits)
	}
}

func TestACanceledWaitStops(t *testing.T) {
	srv := &server{statuses: []int{http.StatusTooManyRequests}}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	c, err := New(WithAPIKey("k"), WithBaseURL(ts.URL))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = c.ListVenuesWithResponse(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v", err)
	}
	if time.Since(start) > 400*time.Millisecond {
		t.Fatal("the wait did not stop with the context")
	}
}

func TestOnlyGetIsRetried(t *testing.T) {
	srv := &server{statuses: []int{http.StatusTooManyRequests, http.StatusOK}}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	rt := &retryTransport{base: http.DefaultTransport, max: 3, maxWait: time.Second,
		sleep: func(context.Context, time.Duration) error { return nil }}
	req, _ := http.NewRequest(http.MethodPost, ts.URL, strings.NewReader("{}"))
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests || srv.count() != 1 {
		t.Fatalf("POST: status %d after %d requests", resp.StatusCode, srv.count())
	}
}

func TestRetryAfter(t *testing.T) {
	for v, want := range map[string]time.Duration{
		"3":    3 * time.Second,
		" 3 ":  3 * time.Second,
		"0":    0,
		"1.5":  1500 * time.Millisecond,
		"-1":   0,
		"1e30": time.Duration(math.MaxInt64),
	} {
		got, ok := retryAfter(v)
		if !ok || got != want {
			t.Fatalf("%q: %v %v, want %v", v, got, ok, want)
		}
	}
	for _, v := range []string{"", "soon", "NaN", "Inf", "Sat, 14 Nov 2026 12:00:10 GMT"} {
		if _, ok := retryAfter(v); ok {
			t.Fatalf("%q read as a wait", v)
		}
	}
}
