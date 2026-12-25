// Package skewtape is the Go client for the Skewtape API. Beta: it is
// generated from the OpenAPI spec and may change with the next release.
//
// The calls are generated into package generated, which nobody edits: the
// tape repository regenerates it from the spec. This package adds what every
// call needs: the API key, a User-Agent, and retries of a GET, as the Python
// and TypeScript SDKs do: one the API asks to slow down, a 429 whose error
// code is rate_limited, or that carries no error envelope (a proxy's); and a
// 503, which the API answers when it could not reach its database for a
// moment. Any other answer, a quota_exceeded 429 included, and a request that
// gets no answer return at once.
//
//	c, err := skewtape.New() // the key from SKEWTAPE_API_KEY
//	resp, err := c.ListVenuesWithResponse(ctx)
//
// c.Stream reads the live feed and reconnects by itself (stream.go).
package skewtape

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/skewtape/skewtape-go/generated"
)

const (
	// DefaultBaseURL is the API's production host.
	DefaultBaseURL = "https://api.skewtape.com"
	// APIKeyEnv names the environment variable New reads the key from when
	// no key is given.
	APIKeyEnv = "SKEWTAPE_API_KEY" //nolint:gosec // G101: a variable's name, not a key
	// Version is this SDK's version: its major and minor are the API's.
	Version = "0.1.15"

	defaultMaxRetries   = 3
	defaultMaxRetryWait = 30 * time.Second
	// defaultRetryWait is the wait before retrying a 429 or a 503 that gives
	// no Retry-After, as in the Python and TypeScript SDKs.
	defaultRetryWait = time.Second
	// maxEnvelope bounds how much of a 429's body is read for its error code,
	// and how much of a body is read and dropped before a retry.
	maxEnvelope = 64 << 10
)

// ErrNoAPIKey is returned by New when no key is given and APIKeyEnv is empty.
var ErrNoAPIKey = errors.New("skewtape: no API key: pass WithAPIKey or set " + APIKeyEnv)

// Client is the generated client with its responses decoded, sending the key
// and the User-Agent and retrying as the package says.
type Client struct {
	*generated.ClientWithResponses
	// baseURL, wsHTTP and key are what Stream needs: the API host, the HTTP
	// client its upgrade goes through (the caller's transport, without the
	// GET retries), and the key, behind a function so that printing a
	// Client never shows it.
	baseURL string
	wsHTTP  *http.Client
	key     func() string
}

type config struct {
	baseURL      string
	apiKey       string
	httpClient   *http.Client
	maxRetries   int
	maxRetryWait time.Duration
	sleep        func(context.Context, time.Duration) error
}

// Option changes New's defaults.
type Option func(*config)

// WithAPIKey sets the API key; without it New reads APIKeyEnv.
func WithAPIKey(key string) Option { return func(c *config) { c.apiKey = key } }

// WithBaseURL sets the API host, DefaultBaseURL by default.
func WithBaseURL(url string) Option { return func(c *config) { c.baseURL = url } }

// WithHTTPClient sets the HTTP client the calls go through; its Transport
// is wrapped with the retries. http.DefaultClient's transport by default.
func WithHTTPClient(hc *http.Client) Option { return func(c *config) { c.httpClient = hc } }

// WithMaxRetries sets how many times a GET is sent again, in all, after a
// rate_limited 429 or a 503: 3 by default; 0 retries nothing.
func WithMaxRetries(n int) Option { return func(c *config) { c.maxRetries = n } }

// WithMaxRetryWait sets the longest wait before a retry, 30 seconds by
// default. A wait longer than it (the Retry-After, or one second without it)
// is not waited for: the response is returned as it is.
func WithMaxRetryWait(d time.Duration) Option { return func(c *config) { c.maxRetryWait = d } }

// New returns a Client for the API.
func New(opts ...Option) (*Client, error) {
	cfg := config{
		baseURL:      DefaultBaseURL,
		maxRetries:   defaultMaxRetries,
		maxRetryWait: defaultMaxRetryWait,
		sleep:        sleepCtx,
	}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.apiKey == "" {
		cfg.apiKey = strings.TrimSpace(os.Getenv(APIKeyEnv))
	}
	if cfg.apiKey == "" {
		return nil, ErrNoAPIKey
	}
	base := http.DefaultTransport
	hc := &http.Client{}
	if cfg.httpClient != nil {
		copied := *cfg.httpClient
		hc = &copied
		if hc.Transport != nil {
			base = hc.Transport
		}
	}
	hc.Transport = &retryTransport{base: base, max: cfg.maxRetries, maxWait: cfg.maxRetryWait, sleep: cfg.sleep}
	key := cfg.apiKey
	c, err := generated.NewClientWithResponses(strings.TrimRight(cfg.baseURL, "/"),
		generated.WithHTTPClient(hc),
		// The generated client runs a call's own request editors after
		// this one, so a key one call sets is the one sent.
		generated.WithRequestEditorFn(func(_ context.Context, req *http.Request) error {
			req.Header.Set("X-API-Key", key)
			req.Header.Set("User-Agent", "skewtape-go/"+Version)
			return nil
		}))
	if err != nil {
		return nil, err
	}
	ws := &http.Client{Transport: base}
	if cfg.httpClient != nil {
		copied := *cfg.httpClient
		ws = &copied
	}
	return &Client{
		ClientWithResponses: c,
		baseURL:             strings.TrimRight(cfg.baseURL, "/"),
		wsHTTP:              ws,
		key:                 func() string { return key },
	}, nil
}

// retryTransport retries a GET or HEAD the API answered 429 with the error
// code rate_limited, or with no error code (no envelope, as a proxy's 429), or
// answered 503, up to max times in all: after the response's Retry-After in
// seconds, or one second without it, never longer than maxWait. The API
// answers 503 when it could not reach its database for a moment, the key
// neither accepted nor refused, so a read is safe to send again. Every other
// answer, a quota_exceeded 429 included, a transport error and other methods
// pass through once: the one POST, a download link, is logged against the
// account each time it is given.
type retryTransport struct {
	base    http.RoundTripper
	max     int
	maxWait time.Duration
	sleep   func(context.Context, time.Duration) error
}

func (t *retryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		return t.base.RoundTrip(req)
	}
	for attempt := 0; ; attempt++ {
		resp, err := t.base.RoundTrip(req)
		if err != nil || attempt >= t.max || req.Context().Err() != nil {
			return resp, err
		}
		switch resp.StatusCode {
		case http.StatusTooManyRequests:
			if !rateLimited(resp) {
				return resp, nil
			}
		case http.StatusServiceUnavailable:
		default:
			return resp, nil
		}
		wait, ok := retryAfter(resp.Header.Get("Retry-After"))
		if !ok {
			wait = defaultRetryWait
		}
		if wait > t.maxWait {
			return resp, nil
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxEnvelope))
		_ = resp.Body.Close()
		if serr := t.sleep(req.Context(), wait); serr != nil {
			return nil, serr
		}
	}
}

// rateLimited says whether a 429 is one to retry: its error envelope's code is
// rate_limited, or it has no code (no envelope, as a proxy's 429, or an
// error without one), as the TypeScript SDK decides. The body is read up to
// maxEnvelope and put back, so the caller reads it whole; a body that cannot
// be read is not retried, and the caller gets its error.
func rateLimited(resp *http.Response) bool {
	head, err := io.ReadAll(io.LimitReader(resp.Body, maxEnvelope))
	resp.Body = readCloser{Reader: io.MultiReader(bytes.NewReader(head), resp.Body), Closer: resp.Body}
	if err != nil {
		return false
	}
	var env struct {
		Error *struct {
			Code *string `json:"code"`
		} `json:"error"`
	}
	if json.Unmarshal(head, &env) != nil || env.Error == nil || env.Error.Code == nil {
		return true
	}
	return *env.Error.Code == "rate_limited"
}

type readCloser struct {
	io.Reader
	io.Closer
}

// retryAfter reads a Retry-After header as seconds, a decimal number as the
// Python and TypeScript SDKs read it: a negative one is no wait; anything
// else (an HTTP date, which the API never sends) is not a wait.
func retryAfter(v string) (time.Duration, bool) {
	s, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil || math.IsNaN(s) || math.IsInf(s, 0) {
		return 0, false
	}
	if s <= 0 {
		return 0, true
	}
	if s >= float64(math.MaxInt64)/float64(time.Second) {
		return time.Duration(math.MaxInt64), true
	}
	return time.Duration(s * float64(time.Second)), true
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
