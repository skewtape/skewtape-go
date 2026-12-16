package skewtape

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const streamTestKey = "st_live_streamtestkey0123456789"

// fakeFeed is a local stand-in for GET /v1/feed: script runs once per
// connection, in the handler, and refuse may answer a connection's upgrade
// with an HTTP status instead.
type fakeFeed struct {
	t      *testing.T
	srv    *httptest.Server
	script func(n int, c *fakeConn)
	refuse func(n int) int
	// delay holds a connection's upgrade this long first, as a slow network.
	delay func(n int) time.Duration
	n     atomic.Int32

	mu      sync.Mutex
	headers []http.Header
	subs    []map[string]any
	pings   map[int]int
}

func newFakeFeed(t *testing.T, script func(n int, c *fakeConn)) *fakeFeed {
	t.Helper()
	f := &fakeFeed{t: t, script: script, pings: map[int]int{}}
	f.srv = httptest.NewUnstartedServer(http.HandlerFunc(f.serve))
	f.srv.Start()
	t.Cleanup(f.srv.Close)
	return f
}

func newTLSFakeFeed(t *testing.T, script func(n int, c *fakeConn)) *fakeFeed {
	t.Helper()
	f := &fakeFeed{t: t, script: script, pings: map[int]int{}}
	f.srv = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeFeed) serve(w http.ResponseWriter, r *http.Request) {
	n := int(f.n.Add(1))
	f.mu.Lock()
	f.headers = append(f.headers, r.Header.Clone())
	f.mu.Unlock()
	if f.delay != nil {
		time.Sleep(f.delay(n))
	}
	if f.refuse != nil {
		if code := f.refuse(n); code != 0 {
			http.Error(w, "refused", code)
			return
		}
	}
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return
	}
	defer func() { _ = ws.CloseNow() }()
	if f.script != nil {
		f.script(n, &fakeConn{ws: ws, f: f, n: n})
	}
}

func (f *fakeFeed) connections() int { return int(f.n.Load()) }

func (f *fakeFeed) subscribes() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.subs...)
}

type fakeConn struct {
	ws *websocket.Conn
	f  *fakeFeed
	n  int
}

func (c *fakeConn) send(v any) {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	c.sendRaw(string(data))
}

func (c *fakeConn) sendRaw(text string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = c.ws.Write(ctx, websocket.MessageText, []byte(text))
}

// recv reads the client's next message that is not a ping; nil once it is gone.
func (c *fakeConn) recv() map[string]any {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		_, data, err := c.ws.Read(ctx)
		if err != nil {
			return nil
		}
		var m map[string]any
		if json.Unmarshal(data, &m) != nil {
			return nil
		}
		if m["op"] == "ping" {
			c.f.mu.Lock()
			c.f.pings[c.n]++
			c.f.mu.Unlock()
			continue
		}
		return m
	}
}

// subscribe waits for the client's subscribe and records it.
func (c *fakeConn) subscribe() map[string]any {
	m := c.recv()
	if m == nil || m["op"] != "subscribe" {
		c.f.t.Errorf("connection %d: want a subscribe, got %v", c.n, m)
		return map[string]any{}
	}
	c.f.mu.Lock()
	c.f.subs = append(c.f.subs, m)
	c.f.mu.Unlock()
	return m
}

func (c *fakeConn) hello(seq int64) {
	c.send(map[string]any{"op": "hello", "seq": seq, "heartbeat_seconds": 30, "server_time": "2026-11-15T22:00:00Z"})
}

// open says hello, waits for the subscribe and answers subscribed.
func (c *fakeConn) open(seq int64) map[string]any {
	c.hello(seq)
	sub := c.subscribe()
	c.subscribed(sub, seq)
	return sub
}

func (c *fakeConn) subscribed(sub map[string]any, replayTo int64) {
	c.send(map[string]any{"op": "subscribed", "topics": sub["topics"], "resume_from": sub["resume_from"], "replay_to": replayTo})
}

func (c *fakeConn) event(seq int64) {
	c.send(map[string]any{"op": "event", "seq": seq, "topic": "markets", "kind": "market_updated", "venue": "kalshi",
		"payload": map[string]any{"market_id": fmt.Sprint("m", seq), "conn": c.n}})
}

// connOf is the fake connection that sent an event.
func connOf(t *testing.T, msg FeedMessage) int {
	t.Helper()
	var p struct {
		Conn int `json:"conn"`
	}
	require(t, json.Unmarshal(msg.Payload, &p) == nil, "payload %s", msg.Payload)
	return p.Conn
}

func require(t *testing.T, ok bool, format string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(format, args...)
	}
}

func (c *fakeConn) serverError(code, message string) {
	c.send(map[string]any{"op": "error", "code": code, "message": message, "docs_url": "https://docs.skewtape.com/errors#" + code})
}

func (c *fakeConn) closeWith(code websocket.StatusCode, reason string) { _ = c.ws.Close(code, reason) }

// drop ends the connection with no close frame, as a network drop.
func (c *fakeConn) drop() { _ = c.ws.CloseNow() }

// hold keeps the connection until the client goes, at most 10 s.
func (c *fakeConn) hold() {
	for c.recv() != nil {
	}
}

// waitFor waits for the test to say go on, at most 10 s.
func waitFor(ch <-chan struct{}) {
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
	}
}

// sleeps records the stream's waits and returns at once.
type sleeps struct {
	mu sync.Mutex
	d  []time.Duration
}

func (s *sleeps) sleep(_ context.Context, d time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.d = append(s.d, d)
	return nil
}

func (s *sleeps) got() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Duration(nil), s.d...)
}

// testStream opens a stream on f through a Client, with the waits recorded
// and the jitter at 1, so every wait is its full length.
func testStream(t *testing.T, f *fakeFeed, opts StreamOptions, clientOpts ...Option) (*Stream, *sleeps) {
	t.Helper()
	c, err := New(append([]Option{WithAPIKey(streamTestKey), WithBaseURL(f.srv.URL)}, clientOpts...)...)
	if err != nil {
		t.Fatal(err)
	}
	if len(opts.Topics) == 0 {
		opts.Topics = []string{"markets", "trades"}
	}
	st, err := c.Stream(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	w := &sleeps{}
	st.sleep = w.sleep
	st.jitter = func() float64 { return 1 }
	t.Cleanup(func() { _ = st.Close() })
	return st, w
}

func mustNext(t *testing.T, st *Stream) FeedMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	msg, err := st.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	return msg
}

func nextErr(t *testing.T, st *Stream) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	msg, err := st.Next(ctx)
	if err == nil {
		t.Fatalf("Next: want an error, got %s", msg.Raw)
	}
	return err
}

func seqOf(t *testing.T, msg FeedMessage) int64 {
	t.Helper()
	if msg.Op != "event" || msg.Seq == nil {
		t.Fatalf("want an event, got %s", msg.Raw)
	}
	return *msg.Seq
}

func wantSeqs(t *testing.T, st *Stream, seqs ...int64) {
	t.Helper()
	for _, want := range seqs {
		if got := seqOf(t, mustNext(t, st)); got != want {
			t.Fatalf("seq %d, want %d", got, want)
		}
	}
}

func wantResumeFrom(t *testing.T, sub map[string]any, want any) {
	t.Helper()
	got, ok := sub["resume_from"]
	if want == nil {
		if ok {
			t.Fatalf("subscribe has resume_from %v, want none", got)
		}
		return
	}
	if got != want {
		t.Fatalf("subscribe resume_from %v, want %v", got, want)
	}
}

func wantWaits(t *testing.T, w *sleeps, want ...time.Duration) {
	t.Helper()
	if got := w.got(); !slices.Equal(got, want) {
		t.Fatalf("waits %v, want %v", got, want)
	}
}

// The stream resumes from the last event it handed over across a dropped
// connection: the key in the upgrade's header, the first subscribe with no
// resume_from, the second from the last seq, after one backoff.
func TestStreamResumesFromTheLastEventAcrossADrop(t *testing.T) {
	drop := make(chan struct{})
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		switch n {
		case 1:
			c.open(10)
			c.event(11)
			c.event(12)
			waitFor(drop)
			c.drop()
		case 2:
			c.hello(15)
			c.subscribed(c.subscribe(), 15)
			c.event(13)
			c.event(14)
			c.event(15)
			c.hold()
		}
	})
	st, w := testStream(t, f, StreamOptions{Topics: []string{"trades"}, Venues: []string{"kalshi"},
		Markets: []MarketRef{{Venue: "polymarket", MarketID: "0xabc"}}, Events: []string{"me_1"}})
	wantSeqs(t, st, 11, 12)
	close(drop)
	wantSeqs(t, st, 13, 14, 15)

	subs := f.subscribes()
	if len(subs) != 2 {
		t.Fatalf("subscribes %v", subs)
	}
	wantResumeFrom(t, subs[0], nil)
	wantResumeFrom(t, subs[1], float64(12))
	if !reflect.DeepEqual(subs[0]["venues"], []any{"kalshi"}) || !reflect.DeepEqual(subs[0]["events"], []any{"me_1"}) ||
		!reflect.DeepEqual(subs[0]["markets"], []any{map[string]any{"venue": "polymarket", "market_id": "0xabc"}}) ||
		!reflect.DeepEqual(subs[1]["topics"], []any{"trades"}) {
		t.Fatalf("the subscription is not sent as given: %v", subs)
	}
	f.mu.Lock()
	h := f.headers[0]
	f.mu.Unlock()
	if h.Get("X-API-Key") != streamTestKey || h.Get("User-Agent") != "skewtape-go/"+Version {
		t.Fatalf("upgrade headers %v", h)
	}
	wantWaits(t, w, time.Second)
	if last, ok := st.LastSeq(); !ok || last != 15 {
		t.Fatalf("LastSeq %d %v", last, ok)
	}
	if resume, ok := st.ResumeFrom(); !ok || resume != 15 {
		t.Fatalf("ResumeFrom %d %v", resume, ok)
	}
	if sub, ok := st.Subscribed(); !ok || sub.Op != "subscribed" {
		t.Fatalf("Subscribed %v", sub)
	} else if replayTo, ok := sub.Int("replay_to"); !ok || replayTo != 15 {
		t.Fatalf("replay_to %d", replayTo)
	}
}

// A stream that handed over nothing resumes from the first hello's seq, so a
// quiet stream misses nothing across a drop.
func TestStreamQuietResumesFromTheFirstHello(t *testing.T) {
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		switch n {
		case 1:
			c.open(100)
			c.drop()
		case 2:
			c.hello(103)
			c.subscribed(c.subscribe(), 103)
			c.event(101)
			c.hold()
		}
	})
	st, _ := testStream(t, f, StreamOptions{})
	wantSeqs(t, st, 101)
	subs := f.subscribes()
	wantResumeFrom(t, subs[0], nil)
	wantResumeFrom(t, subs[1], float64(100))
}

// ResumeFrom given starts the first subscribe there.
func TestStreamStartsFromResumeFromGiven(t *testing.T) {
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.open(50)
		c.event(43)
		c.hold()
	})
	start := int64(42)
	st, _ := testStream(t, f, StreamOptions{ResumeFrom: &start})
	if last, ok := st.LastSeq(); !ok || last != 42 {
		t.Fatalf("LastSeq %d %v", last, ok)
	}
	wantSeqs(t, st, 43)
	wantResumeFrom(t, f.subscribes()[0], float64(42))
}

// A close reason's resume_from, and a reconnect notice's, count only once
// that connection's subscription ran; a reconnect notice reconnects at once.
func TestStreamCloseReasonCountsOnlyOnceSubscribed(t *testing.T) {
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		switch n {
		case 1:
			c.hello(5)
			c.subscribe()
			c.closeWith(4000, "age limit; resume_from=50")
		case 2:
			c.open(6)
			c.closeWith(4000, "age limit; resume_from=60")
		case 3:
			c.open(7)
			c.send(map[string]any{"op": "reconnect", "resume_from": 70, "in_seconds": 0})
			c.hold()
		case 4:
			c.open(8)
			c.event(71)
			c.hold()
		}
	})
	st, w := testStream(t, f, StreamOptions{})
	wantSeqs(t, st, 71)
	subs := f.subscribes()
	wantResumeFrom(t, subs[1], float64(5))
	wantResumeFrom(t, subs[2], float64(60))
	wantResumeFrom(t, subs[3], float64(70))
	wantWaits(t, w, time.Second, time.Second)
}

// A resync is handed over and raises the resume point to its head.
func TestStreamResyncRaisesTheResumePoint(t *testing.T) {
	drop := make(chan struct{})
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		switch n {
		case 1:
			c.open(5)
			c.send(map[string]any{"op": "resync", "resume_from": 1, "floor": 150, "head": 200, "reason": "below_window"})
			waitFor(drop)
			c.drop()
		case 2:
			c.open(201)
			c.event(201)
			c.hold()
		}
	})
	st, _ := testStream(t, f, StreamOptions{})
	msg := mustNext(t, st)
	if head, ok := msg.Int("head"); msg.Op != "resync" || !ok || head != 200 {
		t.Fatalf("want the resync, got %s", msg.Raw)
	}
	if resume, _ := st.ResumeFrom(); resume != 200 {
		t.Fatalf("ResumeFrom %d, want 200", resume)
	}
	close(drop)
	wantSeqs(t, st, 201)
	wantResumeFrom(t, f.subscribes()[1], float64(200))
}

// The closes reconnecting cannot fix end the stream at once, by kind, and
// every later Next says the same.
func TestStreamFinalCloses(t *testing.T) {
	for _, tc := range []struct {
		code websocket.StatusCode
		kind error
	}{
		{4001, ErrAuthentication}, {4029, ErrAuthentication}, {4003, ErrForbiddenPlan},
		{4008, ErrForbiddenPlan}, {4400, ErrInvalidRequest}, {1009, ErrInvalidRequest},
	} {
		t.Run(fmt.Sprint(tc.code), func(t *testing.T) {
			f := newFakeFeed(t, func(_ int, c *fakeConn) {
				c.hello(1)
				c.subscribe()
				c.closeWith(tc.code, "the reason")
			})
			st, w := testStream(t, f, StreamOptions{})
			err := nextErr(t, st)
			var se *StreamError
			if !errors.Is(err, tc.kind) || !errors.As(err, &se) || se.Code != fmt.Sprint(int(tc.code)) || !strings.Contains(err.Error(), "the reason") {
				t.Fatalf("got %v", err)
			}
			if again := nextErr(t, st); !errors.Is(again, err) {
				t.Fatalf("a later Next: %v", again)
			}
			wantWaits(t, w)
			if f.connections() != 1 {
				t.Fatalf("%d connections, want 1", f.connections())
			}
		})
	}
}

// The closes the feed says to reconnect on (1011 a server error among them)
// reconnect after one backoff, from the last event.
func TestStreamRetriesTheReconnectCloses(t *testing.T) {
	for _, code := range []websocket.StatusCode{1011, 4000, 4009, 1001} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			f := newFakeFeed(t, func(n int, c *fakeConn) {
				if n == 1 {
					c.open(0)
					c.event(1)
					c.closeWith(code, "go on")
					return
				}
				c.open(1)
				c.event(2)
				c.hold()
			})
			st, w := testStream(t, f, StreamOptions{})
			wantSeqs(t, st, 1, 2)
			wantResumeFrom(t, f.subscribes()[1], float64(1))
			wantWaits(t, w, time.Second)
		})
	}
}

// A key the feed could not check (its database out of reach) is an internal
// error and a 1011 close before the hello: no verdict on the key, so the
// stream reconnects after the failure backoff, which grows while it lasts. A
// bare 1011 (the error lost, a proxy) backs off the same.
func TestStreamAKeyTheFeedCouldNotCheckBacksOff(t *testing.T) {
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		if n <= 3 {
			if n < 3 {
				c.serverError("internal", "the feed could not check the API key; reconnect in a few seconds")
			}
			c.closeWith(websocket.StatusInternalError, "internal")
			return
		}
		c.open(0)
		c.event(1)
		c.hold()
	})
	st, w := testStream(t, f, StreamOptions{})
	for {
		msg := mustNext(t, st)
		if msg.Op == "event" {
			require(t, *msg.Seq == 1, "seq %d", *msg.Seq)
			break
		}
		require(t, msg.Op == "error" && msg.Code == "internal", "got %+v: the error is told, nothing else", msg)
	}
	wantWaits(t, w, time.Second, 2*time.Second, 4*time.Second)
	require(t, f.connections() == 4, "%d connections, want 4", f.connections())
}

// The wait doubles from 1 s to 30 s, scaled by the jitter, and MaxReconnects
// failed connections in a row end the stream.
func TestStreamBackoffDoublesToItsCapAndGivesUp(t *testing.T) {
	f := newFakeFeed(t, nil)
	f.refuse = func(int) int { return http.StatusServiceUnavailable }
	tries := 8
	st, w := testStream(t, f, StreamOptions{MaxReconnects: &tries})
	err := nextErr(t, st)
	if !errors.Is(err, ErrGaveUp) || !strings.Contains(err.Error(), "after 9 tries") {
		t.Fatalf("got %v", err)
	}
	s := time.Second
	wantWaits(t, w, s, 2*s, 4*s, 8*s, 16*s, 30*s, 30*s, 30*s)
	if f.connections() != 9 {
		t.Fatalf("%d connections, want 9", f.connections())
	}

	g := newFakeFeed(t, nil)
	g.refuse = func(int) int { return http.StatusBadGateway }
	one := 1
	st, w = testStream(t, g, StreamOptions{MaxReconnects: &one})
	st.jitter = func() float64 { return 0 }
	_ = nextErr(t, st)
	wantWaits(t, w, 500*time.Millisecond)
}

// An upgrade refused with a 4xx other than 429 ends the stream: the key or
// the base URL is wrong. A 429 is retried.
func TestStreamRefusedUpgrade(t *testing.T) {
	f := newFakeFeed(t, nil)
	f.refuse = func(int) int { return http.StatusUnauthorized }
	st, w := testStream(t, f, StreamOptions{})
	err := nextErr(t, st)
	var se *StreamError
	if !errors.Is(err, ErrConfiguration) || !errors.As(err, &se) || se.Code != "401" || strings.Contains(err.Error(), streamTestKey) {
		t.Fatalf("got %v", err)
	}
	wantWaits(t, w)

	g := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.open(0)
		c.event(1)
		c.hold()
	})
	g.refuse = func(n int) int {
		if n == 1 {
			return http.StatusTooManyRequests
		}
		return 0
	}
	st, w = testStream(t, g, StreamOptions{})
	wantSeqs(t, st, 1)
	wantWaits(t, w, time.Second)
}

// A certificate the client cannot verify ends the stream at once, rather than
// reconnecting without end; the caller's HTTP client, which trusts it,
// connects.
func TestStreamCertificateFailureIsFinal(t *testing.T) {
	f := newTLSFakeFeed(t, func(_ int, c *fakeConn) {
		c.open(0)
		c.event(1)
		c.hold()
	})
	st, w := testStream(t, f, StreamOptions{})
	err := nextErr(t, st)
	if !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "TLS certificate could not be verified") {
		t.Fatalf("got %v", err)
	}
	wantWaits(t, w)

	st, _ = testStream(t, f, StreamOptions{}, WithHTTPClient(f.srv.Client()))
	wantSeqs(t, st, 1)
}

// replay_limited is handed over, then waited out (the wait it names) and the
// subscription sent again on the same connection.
func TestStreamReplayLimited(t *testing.T) {
	drop := make(chan struct{})
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		switch n {
		case 1:
			c.open(5)
			c.event(6)
			waitFor(drop)
			c.drop()
		case 2:
			c.hello(9)
			c.subscribe()
			c.serverError("replay_limited", "Replays are limited to 2 a minute and 12 an hour; try again in 7 seconds.")
			c.subscribed(c.subscribe(), 9)
			c.event(7)
			c.hold()
		}
	})
	st, w := testStream(t, f, StreamOptions{})
	wantSeqs(t, st, 6)
	close(drop)
	msg := mustNext(t, st)
	if msg.Op != "error" || msg.Code != "replay_limited" {
		t.Fatalf("want the refusal, got %s", msg.Raw)
	}
	wantSeqs(t, st, 7)
	subs := f.subscribes()
	wantResumeFrom(t, subs[1], float64(6))
	wantResumeFrom(t, subs[2], float64(6))
	wantWaits(t, w, time.Second, 7*time.Second)
	if f.connections() != 2 {
		t.Fatalf("%d connections, want 2: the refusal is retried on its connection", f.connections())
	}
}

// Refused replays in a row count toward MaxReconnects: past it the stream
// gives up, after handing the refusal over.
func TestStreamReplayLimitedCountsTowardMaxReconnects(t *testing.T) {
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.hello(9)
		c.subscribe()
		c.serverError("replay_limited", "try again in 3 seconds")
		c.subscribe()
		c.serverError("replay_limited", "try again in 3 seconds")
		c.hold()
	})
	start, one := int64(3), 1
	st, w := testStream(t, f, StreamOptions{ResumeFrom: &start, MaxReconnects: &one})
	for range 2 {
		if msg := mustNext(t, st); msg.Code != "replay_limited" {
			t.Fatalf("want the refusal, got %s", msg.Raw)
		}
	}
	err := nextErr(t, st)
	var se *StreamError
	if !errors.Is(err, ErrGaveUp) || !errors.As(err, &se) || se.Code != "replay_limited" || !strings.Contains(err.Error(), "refused 2 replays") {
		t.Fatalf("got %v", err)
	}
	wantWaits(t, w, 3*time.Second)
}

// not_ready waits the failure backoff, then subscribes again; it is not
// handed over.
func TestStreamNotReadyWaitsThenSubscribesAgain(t *testing.T) {
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.hello(0)
		c.subscribe()
		c.serverError("not_ready", "The feed is starting.")
		c.subscribed(c.subscribe(), 0)
		c.event(1)
		c.hold()
	})
	st, w := testStream(t, f, StreamOptions{})
	wantSeqs(t, st, 1)
	wantWaits(t, w, time.Second)
}

// The connection limit ends a stream on its first connection; on a reconnect
// it is tried again for two minutes, as the stream's own moved connection can
// still count.
func TestStreamConnectionLimit(t *testing.T) {
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.hello(0)
		c.subscribe()
		c.serverError("connection_limit", "Builder holds 3 connections.")
		c.hold()
	})
	st, _ := testStream(t, f, StreamOptions{})
	if err := nextErr(t, st); !errors.Is(err, ErrForbiddenPlan) {
		t.Fatalf("got %v", err)
	}

	var later atomic.Bool
	drop := make(chan struct{})
	g := newFakeFeed(t, func(n int, c *fakeConn) {
		switch n {
		case 1:
			c.open(0)
			c.event(1)
			waitFor(drop)
			c.drop()
		case 2:
			c.hello(1)
			c.closeWith(4008, "connection limit")
		case 3:
			later.Store(true)
			c.hello(1)
			c.closeWith(4008, "connection limit")
		}
	})
	st, w := testStream(t, g, StreamOptions{})
	t0 := time.Date(2026, 11, 15, 22, 0, 0, 0, time.UTC)
	st.now = func() time.Time {
		if later.Load() {
			return t0.Add(121 * time.Second)
		}
		return t0
	}
	wantSeqs(t, st, 1)
	close(drop)
	err := nextErr(t, st)
	var se *StreamError
	if !errors.Is(err, ErrForbiddenPlan) || !errors.As(err, &se) || se.Code != "4008" {
		t.Fatalf("got %v", err)
	}
	wantWaits(t, w, time.Second, 2*time.Second)
}

// topic_not_in_plan on a first subscribe ends the stream, with the upgrade
// link; after it, it is handed over and the topic left out of the next
// subscription.
func TestStreamTopicNotInPlan(t *testing.T) {
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.hello(0)
		c.subscribe()
		c.send(map[string]any{"op": "error", "code": "topic_not_in_plan", "message": "topic event_spread needs Pro",
			"upgrade_url": "https://www.skewtape.com/#pricing"})
		c.hold()
	})
	st, _ := testStream(t, f, StreamOptions{Topics: []string{"trades", "event_spread"}})
	err := nextErr(t, st)
	var se *StreamError
	if !errors.Is(err, ErrForbiddenPlan) || !errors.As(err, &se) || se.UpgradeURL != "https://www.skewtape.com/#pricing" {
		t.Fatalf("got %v", err)
	}

	drop := make(chan struct{})
	g := newFakeFeed(t, func(n int, c *fakeConn) {
		if n == 1 {
			c.open(0)
			c.serverError("topic_not_in_plan", "topic event_spread needs Pro")
			waitFor(drop)
			c.drop()
			return
		}
		c.open(0)
		c.event(1)
		c.hold()
	})
	st, _ = testStream(t, g, StreamOptions{Topics: []string{"trades", "event_spread"}})
	if msg := mustNext(t, st); msg.Code != "topic_not_in_plan" {
		t.Fatalf("want the error handed over, got %s", msg.Raw)
	}
	close(drop)
	wantSeqs(t, st, 1)
	if topics := g.subscribes()[1]["topics"]; !reflect.DeepEqual(topics, []any{"trades"}) {
		t.Fatalf("next subscription's topics %v", topics)
	}
}

// The error codes that end the stream, whenever they come.
func TestStreamFinalErrorCodes(t *testing.T) {
	for code, kind := range map[string]error{
		"unauthorized": ErrAuthentication, "lookup_rate_limited": ErrAuthentication, "plan_no_feed": ErrForbiddenPlan,
		"venue_blocked": ErrBlocked, "invalid_subscription": ErrInvalidRequest, "unknown_op": ErrInvalidRequest, "bad_message": ErrInvalidRequest,
	} {
		t.Run(code, func(t *testing.T) {
			f := newFakeFeed(t, func(_ int, c *fakeConn) {
				c.open(0)
				c.serverError(code, "no")
				c.hold()
			})
			st, w := testStream(t, f, StreamOptions{})
			err := nextErr(t, st)
			var se *StreamError
			if !errors.Is(err, kind) || !errors.As(err, &se) || se.Code != code || se.DocsURL != "https://docs.skewtape.com/errors#"+code {
				t.Fatalf("got %v", err)
			}
			wantWaits(t, w)
		})
	}
}

// The error codes after which the server closes the connection reconnect.
func TestStreamReconnectErrorCodes(t *testing.T) {
	for _, code := range []string{"slow_consumer", "connection_expired", "internal"} {
		t.Run(code, func(t *testing.T) {
			f := newFakeFeed(t, func(n int, c *fakeConn) {
				c.open(0)
				if n == 1 {
					c.serverError(code, "reconnect")
				} else {
					c.event(1)
				}
				c.hold()
			})
			st, w := testStream(t, f, StreamOptions{})
			wantSeqs(t, st, 1)
			wantWaits(t, w, time.Second)
		})
	}
}

// Events at or below the last seq are dropped; a trade already handed over is
// dropped by its identity, in a batch too (the batch rewritten); a
// trade_withdrawn forgets the identity.
func TestStreamDedupesTrades(t *testing.T) {
	trade := func(seq int64, kind string, payload any) map[string]any {
		return map[string]any{"op": "event", "seq": seq, "topic": "trades", "kind": kind, "venue": "polymarket", "payload": payload}
	}
	fill := func(tx string, index int) map[string]any { return map[string]any{"tx_hash": tx, "log_index": index} }
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.open(0)
		c.send(trade(1, "trade", fill("0xAB", 1)))
		c.send(trade(1, "trade", fill("0xcd", 9)))
		c.send(trade(2, "trade", fill("0xab", 1)))
		c.send(trade(3, "trades_batch", map[string]any{"count": 3, "fills": []any{fill("0xab", 1), fill("0xcd", 2), fill("0xef", 3)}}))
		c.send(trade(4, "trade_withdrawn", map[string]any{"tx_hash": "0xcd", "log_index": 2, "reason": "reorg"}))
		c.send(trade(5, "trade", fill("0xCD", 2)))
		c.send(trade(6, "trades_batch", map[string]any{"count": 1, "fills": []any{fill("0xef", 3)}}))
		c.event(7)
		c.hold()
	})
	st, _ := testStream(t, f, StreamOptions{})
	wantSeqs(t, st, 1)
	batch := mustNext(t, st)
	if seqOf(t, batch) != 3 {
		t.Fatalf("want the batch, got %s", batch.Raw)
	}
	var payload struct {
		Count int `json:"count"`
		Fills []struct {
			TxHash string `json:"tx_hash"`
		} `json:"fills"`
	}
	if err := json.Unmarshal(batch.Payload, &payload); err != nil || payload.Count != 2 || len(payload.Fills) != 2 || payload.Fills[0].TxHash != "0xcd" {
		t.Fatalf("batch payload %s", batch.Payload)
	}
	var raw struct {
		Payload struct {
			Count int `json:"count"`
		} `json:"payload"`
		Seq int `json:"seq"`
	}
	if err := json.Unmarshal(batch.Raw, &raw); err != nil || raw.Payload.Count != 2 || raw.Seq != 3 {
		t.Fatalf("batch raw %s", batch.Raw)
	}
	wantSeqs(t, st, 4, 5, 7)
}

// The identities kept are the newest StreamDedupeTrades.
func TestTradeSetKeepsTheNewest(t *testing.T) {
	s := newTradeSet(2)
	s.add("a")
	s.add("b")
	s.add("c")
	if s.has("a") || !s.has("b") || !s.has("c") {
		t.Fatal("the oldest is not the one dropped")
	}
	s.remove("b")
	s.add("b")
	s.add("d")
	if s.has("c") || !s.has("b") || !s.has("d") {
		t.Fatal("a forgotten identity added again is new")
	}
}

// The stream pings every heartbeat and reconnects when nothing comes for two.
func TestStreamReconnectsAfterTwoSilentHeartbeats(t *testing.T) {
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		if n == 1 {
			c.send(map[string]any{"op": "hello", "seq": 0, "heartbeat_seconds": 0.1})
			c.subscribed(c.subscribe(), 0)
			c.hold() // silent: pings unanswered
			return
		}
		c.open(0)
		c.event(1)
		c.hold()
	})
	st, w := testStream(t, f, StreamOptions{})
	wantSeqs(t, st, 1)
	f.mu.Lock()
	pings := f.pings[1]
	f.mu.Unlock()
	if pings == 0 {
		t.Fatal("no ping on the silent connection")
	}
	wantWaits(t, w, time.Second)
}

// A caller that falls behind makes the stream reconnect from the last event
// it handed over, rather than hold more; nothing is lost or given twice.
func TestStreamReconnectsWhenTheCallerFallsBehind(t *testing.T) {
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		if n == 1 {
			c.open(0)
			for seq := int64(1); seq <= 10; seq++ {
				c.event(seq)
			}
			c.hold()
			return
		}
		c.hello(10)
		sub := c.subscribe()
		c.subscribed(sub, 10)
		from, _ := sub["resume_from"].(float64)
		for seq := int64(from) + 1; seq <= 10; seq++ {
			c.event(seq)
		}
		c.event(100)
		c.hold()
	})
	st, _ := testStream(t, f, StreamOptions{})
	st.mu.Lock()
	st.maxBuffered = 3
	st.mu.Unlock()
	wantSeqs(t, st, 1)
	// Hold the stream until its reader has stopped at the buffer's bound
	// (before or after the event just taken: it reads as the events come).
	st.mu.Lock()
	c := st.cur
	st.mu.Unlock()
	select {
	case <-c.readDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the reader did not stop at the buffer's bound")
	}
	// The next connection holds as many as a stream does.
	st.mu.Lock()
	st.maxBuffered = StreamMaxBuffered
	st.mu.Unlock()
	// The second connection's subscribe must name the last event the first
	// handed over.
	resumeWant := int64(1)
	for _, want := range []int64{2, 3, 4, 5, 6, 7, 8, 9, 10, 100} {
		msg := mustNext(t, st)
		got := seqOf(t, msg)
		if got != want {
			t.Fatalf("seq %d, want %d", got, want)
		}
		if connOf(t, msg) == 1 {
			resumeWant = got
		}
	}
	if f.connections() != 2 {
		t.Fatalf("%d connections, want 2", f.connections())
	}
	wantResumeFrom(t, f.subscribes()[1], float64(resumeWant))
}

// A message this client cannot read ends the stream, quoted in part.
func TestStreamUnreadableMessageIsFinal(t *testing.T) {
	for _, text := range []string{"not json " + strings.Repeat("x", 300), `{"no":"op"}`} {
		f := newFakeFeed(t, func(_ int, c *fakeConn) {
			c.open(0)
			c.sendRaw(text)
			c.hold()
		})
		st, _ := testStream(t, f, StreamOptions{})
		err := nextErr(t, st)
		if !errors.Is(err, ErrUnreadable) || len(err.Error()) > 320 {
			t.Fatalf("got %v", err)
		}
	}
}

// Close ends a wait at once, and a read; Next then says the stream is
// closed, and Messages ends without an error.
func TestStreamCloseEndsAWaitAndARead(t *testing.T) {
	f := newFakeFeed(t, nil)
	f.refuse = func(int) int { return http.StatusServiceUnavailable }
	st, _ := testStream(t, f, StreamOptions{})
	st.sleep = nil  // the real timer
	st.failures = 5 // the next wait is 30 s
	done := make(chan error, 1)
	go func() {
		_, err := st.Next(context.Background())
		done <- err
	}()
	for f.connections() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	_ = st.Close()
	select {
	case err := <-done:
		if !errors.Is(err, ErrStreamClosed) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not end the wait")
	}

	g := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.open(0)
		c.event(1)
		c.hold()
	})
	st, _ = testStream(t, g, StreamOptions{})
	var seqs []int64
	for msg, err := range st.Messages(context.Background()) {
		if err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, *msg.Seq)
		go func() { _ = st.Close() }()
	}
	if !reflect.DeepEqual(seqs, []int64{1}) {
		t.Fatalf("seqs %v", seqs)
	}
}

// A caller's ctx bounds one Next: the connection goes on, and the next Next
// reads on from it.
func TestStreamCallerContextBoundsOneNext(t *testing.T) {
	more := make(chan struct{})
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.open(0)
		c.event(1)
		waitFor(more)
		c.event(2)
		c.hold()
	})
	st, _ := testStream(t, f, StreamOptions{})
	wantSeqs(t, st, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := st.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	close(more)
	wantSeqs(t, st, 2)
	if f.connections() != 1 {
		t.Fatalf("%d connections, want 1", f.connections())
	}
}

// Printing the client or the stream, with any verb, never shows the key.
func TestStreamNeverShowsTheKey(t *testing.T) {
	f := newFakeFeed(t, nil)
	c, err := New(WithAPIKey(streamTestKey), WithBaseURL(f.srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	st, err := c.Stream(context.Background(), StreamOptions{Topics: []string{"trades"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		for _, v := range []any{c, st} {
			if out := fmt.Sprintf(verb, v); strings.Contains(out, streamTestKey) {
				t.Fatalf("%s of %T shows the key: %s", verb, v, out)
			}
		}
	}
}

// The options a stream cannot run with are refused, and the feed's URL
// follows the base URL's scheme.
func TestStreamOptionsAndFeedURL(t *testing.T) {
	c, err := New(WithAPIKey(streamTestKey))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Stream(context.Background(), StreamOptions{}); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("no topic: %v", err)
	}
	minus := -1
	if _, err := c.Stream(context.Background(), StreamOptions{Topics: []string{"trades"}, MaxReconnects: &minus}); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("negative MaxReconnects: %v", err)
	}
	for base, want := range map[string]string{
		"https://api.skewtape.com/": "wss://api.skewtape.com/v1/feed",
		"http://127.0.0.1:8080":     "ws://127.0.0.1:8080/v1/feed",
	} {
		if got, err := FeedURL(base); err != nil || got != want {
			t.Fatalf("FeedURL(%q) = %q, %v", base, got, err)
		}
	}
	if _, err := FeedURL("ftp://api.skewtape.com"); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("ftp: %v", err)
	}
}

// pollNext calls Next with short deadlines, as a caller polling would, until
// it gets a message or an error other than its own deadline, within limit.
// It tells its own deadline by its own ctx.Err(), as Next's doc says.
func pollNext(t *testing.T, st *Stream, every, limit time.Duration) (FeedMessage, int, error) {
	t.Helper()
	deadline := time.Now().Add(limit)
	calls := 0
	for time.Now().Before(deadline) {
		calls++
		ctx, cancel := context.WithTimeout(context.Background(), every)
		msg, err := st.Next(ctx)
		own := ctx.Err()
		cancel()
		if err == nil || own == nil {
			return msg, calls, err
		}
	}
	t.Fatalf("nothing within %v", limit)
	return FeedMessage{}, calls, nil
}

// scaledSleep is the stream's real wait, d divided by 20, ended only by the
// context it is given (the stream's).
func scaledSleep(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d / 20):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// A caller polling Next with short deadlines does not cut the backoff short
// (the #166 review's B1): the waits between failed connections are waited out
// in full under the stream's context, and MaxReconnects counts connections,
// not calls.
func TestStreamBackoffOutlivesShortNextDeadlines(t *testing.T) {
	f := newFakeFeed(t, nil)
	f.refuse = func(int) int { return http.StatusServiceUnavailable }
	tries := 3
	st, _ := testStream(t, f, StreamOptions{MaxReconnects: &tries})
	st.sleep = nil // the real timer
	st.backoffFirst, st.backoffMax = 40*time.Millisecond, time.Second
	began := time.Now()
	_, calls, err := pollNext(t, st, 10*time.Millisecond, 10*time.Second)
	if !errors.Is(err, ErrGaveUp) {
		t.Fatalf("got %v", err)
	}
	if took := time.Since(began); took < 280*time.Millisecond {
		t.Fatalf("gave up after %v: the waits (40 + 80 + 160 ms) were cut short", took)
	}
	if f.connections() != 4 || calls < 10 {
		t.Fatalf("%d connections over %d calls, want 4 connections however many calls", f.connections(), calls)
	}
}

// A replay_limited wait outlives short Next deadlines: the subscription is
// sent again once it is waited out, on the same connection.
func TestStreamReplayWaitOutlivesShortNextDeadlines(t *testing.T) {
	drop := make(chan struct{})
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		if n == 1 {
			c.open(0)
			c.event(1)
			waitFor(drop)
			c.drop()
			return
		}
		c.hello(1)
		c.subscribe()
		c.serverError("replay_limited", "Replays are limited; try again in 2 seconds.")
		c.subscribed(c.subscribe(), 1)
		c.event(2)
		c.hold()
	})
	st, _ := testStream(t, f, StreamOptions{})
	st.sleep = scaledSleep // 2 s is 100 ms here
	wantSeqs(t, st, 1)
	close(drop)
	msg, _, err := pollNext(t, st, 20*time.Millisecond, 10*time.Second)
	if err != nil || msg.Code != "replay_limited" {
		t.Fatalf("want the refusal, got %s, %v", msg.Raw, err)
	}
	msg, calls, err := pollNext(t, st, 20*time.Millisecond, 10*time.Second)
	if err != nil || seqOf(t, msg) != 2 {
		t.Fatalf("got %s, %v", msg.Raw, err)
	}
	if calls < 2 || len(f.subscribes()) != 3 || f.connections() != 2 {
		t.Fatalf("%d calls, %d subscribes, %d connections; want the wait across calls, 3 subscribes, 2 connections",
			calls, len(f.subscribes()), f.connections())
	}
}

// A not_ready wait outlives short Next deadlines and keeps its connection.
func TestStreamNotReadyWaitOutlivesShortNextDeadlines(t *testing.T) {
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.hello(0)
		c.subscribe()
		c.serverError("not_ready", "The feed is starting.")
		c.subscribed(c.subscribe(), 0)
		c.event(1)
		c.hold()
	})
	st, _ := testStream(t, f, StreamOptions{})
	st.sleep = scaledSleep
	msg, _, err := pollNext(t, st, 10*time.Millisecond, 10*time.Second)
	if err != nil || seqOf(t, msg) != 1 || f.connections() != 1 {
		t.Fatalf("got %s, %v over %d connections", msg.Raw, err, f.connections())
	}
}

// An upgrade slower than a caller's deadline still completes: the stream
// connects under its own context, bounded by its open timeout.
func TestStreamSlowUpgradeOutlivesShortNextDeadlines(t *testing.T) {
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.open(0)
		c.event(1)
		c.hold()
	})
	f.delay = func(n int) time.Duration {
		if n == 1 {
			return 500 * time.Millisecond
		}
		return 0
	}
	st, _ := testStream(t, f, StreamOptions{})
	msg, calls, err := pollNext(t, st, 100*time.Millisecond, 10*time.Second)
	if err != nil || seqOf(t, msg) != 1 {
		t.Fatalf("got %s, %v", msg.Raw, err)
	}
	if f.connections() != 1 || calls < 3 {
		t.Fatalf("%d connections over %d calls, want the first upgrade completed", f.connections(), calls)
	}
}

// The context given to Stream is the stream's: when it ends, the stream ends
// with its error and closes its connection.
func TestStreamEndsWithItsContext(t *testing.T) {
	gone := make(chan struct{})
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.open(0)
		c.event(1)
		c.hold()
		close(gone)
	})
	c, err := New(WithAPIKey(streamTestKey), WithBaseURL(f.srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	st, err := c.Stream(ctx, StreamOptions{Topics: []string{"markets"}})
	if err != nil {
		t.Fatal(err)
	}
	wantSeqs(t, st, 1)
	cancel()
	if err := nextErr(t, st); !errors.Is(err, ErrStreamClosed) || errors.Is(err, context.Canceled) ||
		!strings.Contains(err.Error(), "the context given to Stream ended") {
		t.Fatalf("got %v", err)
	}
	waitFor(gone)
	select {
	case <-gone:
	default:
		t.Fatal("the connection was not closed")
	}
}

// closeHalfDone does Close's first half at the moment the upgrade's 101 is
// back: the stream marked closed, its context still live. That was the
// window the #166 review's B1 found between Close's unlock and its cancel.
type closeHalfDone struct {
	base http.RoundTripper
	st   **Stream
}

func (h closeHalfDone) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := h.base.RoundTrip(r)
	if err == nil && resp.StatusCode == http.StatusSwitchingProtocols {
		st := *h.st
		st.mu.Lock()
		st.closed = true
		st.mu.Unlock()
	}
	return resp, err
}

// A dial that worked as the stream closed ends the stream with
// ErrStreamClosed, never a nil connection (the #166 review's B1: the
// program panicked).
func TestStreamCloseRacingAFinishedDial(t *testing.T) {
	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.hold() // the stream ends before it would read anything
	})
	var st *Stream
	c, err := New(WithAPIKey(streamTestKey), WithBaseURL(f.srv.URL),
		WithHTTPClient(&http.Client{Transport: closeHalfDone{base: http.DefaultTransport, st: &st}}))
	if err != nil {
		t.Fatal(err)
	}
	if st, err = c.Stream(context.Background(), StreamOptions{Topics: []string{"markets"}}); err != nil {
		t.Fatal(err)
	}
	if err := nextErr(t, st); !errors.Is(err, ErrStreamClosed) {
		t.Fatalf("got %v", err)
	}
}

// neverAnswers accepts TCP connections and never answers them, as a stuck
// load balancer would.
func neverAnswers(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var held []net.Conn
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, conn)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			_ = c.Close()
		}
	})
	return "http://" + ln.Addr().String()
}

// A caller that takes any context.DeadlineExceeded for its own deadline still
// sees the stream end (the #166 review's S1): giving up after dials cut by the
// open timeout is ErrGaveUp, not a deadline, and the end of the context given
// to Stream is ErrStreamClosed.
func TestStreamEndIsNeverADeadline(t *testing.T) {
	naive := func(st *Stream) error {
		t.Helper()
		end := time.Now().Add(10 * time.Second)
		for time.Now().Before(end) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			_, err := st.Next(ctx)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				return err
			}
		}
		t.Fatal("the poller never saw the stream end")
		return nil
	}

	c, err := New(WithAPIKey(streamTestKey), WithBaseURL(neverAnswers(t)))
	if err != nil {
		t.Fatal(err)
	}
	one := 1
	st, err := c.Stream(context.Background(), StreamOptions{Topics: []string{"markets"}, MaxReconnects: &one})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	st.openTimeout, st.backoffFirst = 100*time.Millisecond, 20*time.Millisecond
	err = naive(st)
	if !errors.Is(err, ErrGaveUp) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}

	f := newFakeFeed(t, func(_ int, c *fakeConn) {
		c.open(0)
		c.hold()
	})
	sctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	st2, err := c2(t, f).Stream(sctx, StreamOptions{Topics: []string{"markets"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.Close() })
	err = naive(st2)
	if !errors.Is(err, ErrStreamClosed) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}

func c2(t *testing.T, f *fakeFeed) *Client {
	t.Helper()
	c, err := New(WithAPIKey(streamTestKey), WithBaseURL(f.srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// A connection that upgrades and never says hello is stale after the open
// timeout, and the stream reconnects (the #166 review's N1).
func TestStreamReconnectsWithoutAHello(t *testing.T) {
	f := newFakeFeed(t, func(n int, c *fakeConn) {
		if n == 1 {
			c.hold() // upgraded, and silent
			return
		}
		c.open(0)
		c.event(1)
		c.hold()
	})
	st, w := testStream(t, f, StreamOptions{})
	st.openTimeout = 200 * time.Millisecond
	wantSeqs(t, st, 1)
	if f.connections() != 2 {
		t.Fatalf("%d connections, want 2", f.connections())
	}
	wantWaits(t, w, time.Second)
}
