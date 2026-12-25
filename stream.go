package skewtape

// c.Stream: the live feed (GET /v1/feed, a WebSocket) that reconnects by
// itself (ADR-0013: the SDK handles reconnects). The Python and TypeScript
// SDKs' sk.stream do the same, rule for rule.
//
//	st, err := c.Stream(ctx, skewtape.StreamOptions{Topics: []string{"trades"}, Venues: []string{"limitless"}})
//	defer st.Close()
//	for msg, err := range st.Messages(ctx) {
//		if err != nil {
//			return err // what reconnecting cannot fix
//		}
//		if msg.Op == "event" && msg.Kind == "trade" { ... }
//	}
//
// The ctx given to Stream is the stream's own: a goroutine of the stream
// connects, reads, waits between connections and reconnects under it, until
// it ends or Close runs. Next's ctx bounds only that call's wait for a
// message.
//
// Next and Messages hand over the server's messages of interest: every
// event (the feed's own gap notices included), snapshot, resync, and the
// errors that leave the connection running (a topic a plan change took
// away, a subscription replaced). The stream handles the rest:
//
//   - It sends the key in the upgrade's X-API-Key header, subscribes, and on
//     a reconnect subscribes again with resume_from set to the last seq it
//     handed over, so the feed replays what was missed with no gap and no
//     duplicate. Before it handed over any event it resumes from the seq the
//     first connection's hello gave, or the one a close reason or a
//     reconnect notice gave (resume_from=N) on a connection whose
//     subscription ran, so a quiet stream misses nothing either. ResumeFrom
//     is that point, the value to keep.
//   - A replay_limited refusal is handed over, then waited out (the message
//     names the wait) and the subscription sent again; refusals in a row
//     count toward MaxReconnects. not_ready is retried after the failure
//     backoff.
//   - It reconnects on the codes the feed says to reconnect on (4000, 4009,
//     1001, 1011, a dropped connection), at once on a reconnect notice, and
//     after a wait that doubles from 1 s to 30 s, with jitter, when a
//     connection fails. It pings every heartbeat and reconnects when nothing
//     comes back for two of them, and when the caller falls StreamMaxBuffered
//     messages behind, from the last seq it handed over.
//   - It drops a trade it already handed over, by (venue, tx_hash,
//     log_index), as the feed repeats trades across a reconnect, and in a
//     trades_batch the fills already handed over; a trade_withdrawn is
//     handed over and its identity forgotten, so the same trade sent again
//     after it arrives.
//   - A topic a plan change took away is handed over as its error and left
//     out of the next connection's subscription, which keeps the other
//     topics.
//   - It ends with a *StreamError on what reconnecting cannot fix: a bad key
//     (4001, unauthorized, lookup_rate_limited), a plan without the feed or
//     the topic (4003, plan_no_feed, topic_not_in_plan on the first
//     subscribe), the account's connection limit (4008, connection_limit; on
//     a reconnect only after about two minutes, as a moved connection can
//     still count for 90 seconds), a refused subscription (venue_blocked,
//     invalid_subscription), a message the server could not read (4400,
//     1009) or this client cannot, a certificate it cannot verify, and an
//     upgrade the server refused with a 4xx other than 429.
//
// The key is held behind a function: printing the client or the stream,
// with any verb, does not show it, and no error carries it.

import (
	"container/list"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

const (
	// FeedPath is the live feed's path on the API host.
	FeedPath = "/v1/feed"
	// StreamMaxBuffered is how many messages a stream holds that the caller
	// has not taken; past it the stream reconnects from the last seq it
	// handed over, as the server's slow-reader close would.
	StreamMaxBuffered = 10_000
	// StreamDedupeTrades is how many trade identities a stream remembers; a
	// trade older than that many trades is not checked again.
	StreamDedupeTrades = 100_000

	streamBackoffFirst = time.Second
	streamBackoffMax   = 30 * time.Second
	// streamLimitRetry is how long a reconnect refused for the connection
	// limit is tried again: a connection that moved can count for 90 s.
	streamLimitRetry       = 120 * time.Second
	streamHeartbeatDefault = 30 * time.Second
	streamOpenTimeout      = 10 * time.Second
	streamWriteTimeout     = 10 * time.Second
	// streamQuoteMax bounds how much of an unreadable message is quoted.
	streamQuoteMax = 200
)

// The kinds of StreamError, for errors.Is.
var (
	// ErrStreamClosed is what Next returns once Close has run, or once the
	// context given to Stream has ended (the error then says so, and is no
	// context error).
	ErrStreamClosed = errors.New("skewtape: the stream is closed")
	// ErrAuthentication: the key was refused (4001, 4029, unauthorized,
	// lookup_rate_limited).
	ErrAuthentication = errors.New("skewtape: the key was refused")
	// ErrForbiddenPlan: the plan has no feed or not the topic, or the
	// account is at its connection limit.
	ErrForbiddenPlan = errors.New("skewtape: not in the plan")
	// ErrBlocked: the data policy blocks a venue the subscription names.
	ErrBlocked = errors.New("skewtape: blocked by the data policy")
	// ErrInvalidRequest: the server could not read a message of this client,
	// or refused the subscription as written.
	ErrInvalidRequest = errors.New("skewtape: invalid request")
	// ErrConfiguration: the options, the base URL, the TLS setup or the key
	// cannot work, so reconnecting cannot help.
	ErrConfiguration = errors.New("skewtape: configuration")
	// ErrGaveUp: MaxReconnects failed connections, or refused replays, in a row.
	ErrGaveUp = errors.New("skewtape: gave up reconnecting")
	// ErrUnreadable: the server sent a message this client cannot read.
	ErrUnreadable = errors.New("skewtape: unreadable message")
)

// StreamError ends a stream: errors.Is(err, ErrAuthentication) and the
// other kinds above say which. Code is the server's error or close code.
type StreamError struct {
	Kind       error
	Code       string
	Message    string
	DocsURL    string
	UpgradeURL string
	// Err is the cause, when there is one (a close, a dial failure).
	Err error
}

func (e *StreamError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("skewtape: live feed: %s (%s)", e.Message, e.Code)
	}
	return "skewtape: live feed: " + e.Message
}

// Is reports whether target is the error's kind.
func (e *StreamError) Is(target error) bool { return target == e.Kind }

// Unwrap returns the cause, but never a context error: a stream that gave
// up after dials cut by its open timeout must not read as a caller's own
// deadline (errors.Is(err, context.DeadlineExceeded)), or a caller polling
// Next with deadlines would never see it end. The cause's text stays in
// Error.
func (e *StreamError) Unwrap() error {
	if errors.Is(e.Err, context.Canceled) || errors.Is(e.Err, context.DeadlineExceeded) {
		return nil
	}
	return e.Err
}

// MarketRef names one market in a subscription's market filter.
type MarketRef struct {
	Venue    string `json:"venue"`
	MarketID string `json:"market_id"`
}

// StreamOptions is what Client.Stream subscribes to.
type StreamOptions struct {
	// Topics is required: markets, resolutions, trades, matched_events,
	// event_spread.
	Topics []string
	// Venues, Markets and Events filter as the feed's subscribe does.
	Venues  []string
	Markets []MarketRef
	Events  []string
	// ResumeFrom starts from a seq kept earlier (a stream's ResumeFrom): the
	// feed replays the events after it.
	ResumeFrom *int64
	// MaxReconnects bounds the failed connections, and the refused replays,
	// in a row before the stream gives up; nil tries without end.
	MaxReconnects *int
}

// FeedMessage is one message of the feed. Raw is the whole message as the
// server sent it (a trades_batch whose fills were already handed over has
// them taken out, its count with them); the fields are the ones most
// messages carry.
type FeedMessage struct {
	Op       string
	Seq      *int64
	Topic    string
	Kind     string
	Venue    string
	MarketID string
	EventID  string
	Code     string
	Message  string
	Payload  json.RawMessage
	Raw      json.RawMessage
}

// Int reads an integer field of the message (replay_to, head, resume_from).
func (m FeedMessage) Int(field string) (int64, bool) {
	var env map[string]json.RawMessage
	if json.Unmarshal(m.Raw, &env) != nil {
		return 0, false
	}
	return intField(env, field)
}

// FeedURL is the feed's WebSocket URL for an API base URL: https becomes
// wss, http becomes ws.
func FeedURL(baseURL string) (string, error) {
	base := strings.TrimRight(baseURL, "/")
	switch {
	case strings.HasPrefix(base, "https://"):
		return "wss://" + strings.TrimPrefix(base, "https://") + FeedPath, nil
	case strings.HasPrefix(base, "http://"):
		return "ws://" + strings.TrimPrefix(base, "http://") + FeedPath, nil
	}
	return "", &StreamError{Kind: ErrConfiguration, Message: fmt.Sprintf("base URL %q is not http or https", baseURL)}
}

// Stream returns a stream on the live feed (Builder and Pro). ctx is the
// stream's own: connecting, the waits between connections and every read run
// under it until it ends or Close runs. The stream connects on the first Next.
func (c *Client) Stream(ctx context.Context, opts StreamOptions) (*Stream, error) {
	url, err := FeedURL(c.baseURL)
	if err != nil {
		return nil, err
	}
	key := c.key
	return newStream(ctx, url, func() http.Header {
		h := http.Header{}
		h.Set("X-API-Key", key())
		h.Set("User-Agent", "skewtape-go/"+Version)
		return h
	}, c.wsHTTP, opts)
}

// Stream is one subscription to the live feed, across as many connections as
// it takes. A goroutine of its own, started by the first Next, connects,
// reads, waits and reconnects under the stream's context, and hands each
// message over to Next one at a time. Next (or Messages) is called from one
// goroutine; Close, LastSeq, ResumeFrom, Hello and Subscribed from any.
type Stream struct {
	url    string
	header func() http.Header // holds the key: a function, so printing never shows it
	hc     *http.Client

	maxReconnects *int
	openTimeout   time.Duration
	backoffFirst  time.Duration
	backoffMax    time.Duration
	// Tests replace these.
	sleep  func(ctx context.Context, d time.Duration) error
	jitter func() float64
	now    func() time.Time

	// ctx is the stream's own, from Stream's caller; Close cancels it.
	ctx    context.Context
	cancel context.CancelFunc
	// out hands one message at a time from the stream's goroutine to Next,
	// and taken says Next has recorded it (LastSeq) before the goroutine
	// reads on, so a caller's LastSeq is exact once Next returns.
	out   chan FeedMessage
	taken chan struct{}
	start sync.Once
	// done is closed when the stream's goroutine has ended, endErr set before.
	done   chan struct{}
	endErr error

	mu           sync.Mutex
	closed       bool
	maxBuffered  int
	topics       []string
	sub          map[string]any // the subscription but its topics
	lastSeq      int64
	hasLast      bool
	floor        int64 // where to resume when no event was handed over since
	hasFloor     bool
	hello        *FeedMessage
	subscribed   *FeedMessage
	failures     int
	worked       bool // a connection of this stream was subscribed once
	limitedSince time.Time
	cur          *feedConn
	seen         *tradeSet

	// Owned by the stream's goroutine.
	connSent       bool
	connSubscribed bool
}

func newStream(ctx context.Context, url string, header func() http.Header, hc *http.Client, opts StreamOptions) (*Stream, error) {
	if len(opts.Topics) == 0 {
		return nil, &StreamError{Kind: ErrConfiguration, Message: "Stream needs at least one topic"}
	}
	if opts.MaxReconnects != nil && *opts.MaxReconnects < 0 {
		return nil, &StreamError{Kind: ErrConfiguration, Message: "MaxReconnects must not be negative"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if hc == nil {
		hc = http.DefaultClient
	}
	sctx, cancel := context.WithCancel(ctx)
	s := &Stream{
		url:          url,
		header:       header,
		hc:           hc,
		maxBuffered:  StreamMaxBuffered,
		openTimeout:  streamOpenTimeout,
		backoffFirst: streamBackoffFirst,
		backoffMax:   streamBackoffMax,
		jitter:       rand.Float64,
		now:          time.Now,
		ctx:          sctx,
		cancel:       cancel,
		out:          make(chan FeedMessage),
		taken:        make(chan struct{}),
		done:         make(chan struct{}),
		topics:       append([]string(nil), opts.Topics...),
		sub:          map[string]any{},
		seen:         newTradeSet(StreamDedupeTrades),
	}
	if opts.MaxReconnects != nil {
		n := *opts.MaxReconnects
		s.maxReconnects = &n
	}
	if len(opts.Venues) > 0 {
		s.sub["venues"] = append([]string(nil), opts.Venues...)
	}
	if len(opts.Markets) > 0 {
		s.sub["markets"] = append([]MarketRef(nil), opts.Markets...)
	}
	if len(opts.Events) > 0 {
		s.sub["events"] = append([]string(nil), opts.Events...)
	}
	if opts.ResumeFrom != nil {
		s.lastSeq, s.hasLast = *opts.ResumeFrom, true
	}
	return s, nil
}

// String describes the stream without its key.
func (s *Stream) String() string { return "skewtape.Stream{" + s.url + "}" }

// GoString describes the stream without its key, for %#v.
func (s *Stream) GoString() string { return s.String() }

// LastSeq is the seq of the last event handed over, or the ResumeFrom given.
func (s *Stream) LastSeq() (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSeq, s.hasLast
}

// ResumeFrom is where the stream would resume: the last seq handed over, or
// its position before its first event or past a resync, the later of the
// two. Keep this one, not LastSeq, to go on later with
// StreamOptions.ResumeFrom.
func (s *Stream) ResumeFrom() (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resumeFromLocked()
}

func (s *Stream) resumeFromLocked() (int64, bool) {
	switch {
	case s.hasLast && s.hasFloor:
		return max(s.lastSeq, s.floor), true
	case s.hasLast:
		return s.lastSeq, true
	case s.hasFloor:
		return s.floor, true
	}
	return 0, false
}

// Hello is the latest connection's hello.
func (s *Stream) Hello() (FeedMessage, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hello == nil {
		return FeedMessage{}, false
	}
	return *s.hello, true
}

// Subscribed is the latest connection's subscribed answer.
func (s *Stream) Subscribed() (FeedMessage, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.subscribed == nil {
		return FeedMessage{}, false
	}
	return *s.subscribed, true
}

// Close ends the stream: the connection closes, a wait ends, and Next
// returns ErrStreamClosed. It is safe from any goroutine and more than once.
func (s *Stream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	// Cancelled under the lock: no moment holds a closed stream whose context
	// is still live, which a dial that just worked would take for a
	// connection (the #166 review's B1).
	s.cancel()
	c := s.cur
	s.cur = nil
	s.mu.Unlock()
	if c != nil {
		c.end("closed by the client")
	}
	return nil
}

func (s *Stream) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// Messages ranges over the stream: each message, then a final error if one
// ends it. It ends without an error once Close has run.
func (s *Stream) Messages(ctx context.Context) iter.Seq2[FeedMessage, error] {
	return func(yield func(FeedMessage, error) bool) {
		for {
			msg, err := s.Next(ctx)
			if errors.Is(err, ErrStreamClosed) {
				return
			}
			if err != nil {
				yield(FeedMessage{}, err)
				return
			}
			if !yield(msg, nil) {
				return
			}
		}
	}
}

// reconnect says the stream goes on over a new connection: at once, or
// after the failure backoff.
type reconnect struct {
	atOnce bool
	cause  error
}

func (r *reconnect) Error() string { return fmt.Sprintf("reconnect: %v", r.cause) }

// Next returns the next message. ctx bounds only this call's wait for it:
// connecting, the backoff between connections and a replay_limited wait run
// in the stream's goroutine under the stream's own context, so a call ctx
// ends loses nothing and cuts no wait short. Once a *StreamError has ended
// the stream, every call returns it; after Close, or once the context given
// to Stream ended, ErrStreamClosed. No error that ends the stream is a
// context error: a caller polling with deadlines tells its own by its own
// ctx.Err(), and anything else Next returns is the stream's end.
func (s *Stream) Next(ctx context.Context) (FeedMessage, error) {
	s.start.Do(func() { go s.run() })
	select {
	case msg := <-s.out:
		s.commit(msg)
		select {
		case s.taken <- struct{}{}:
		case <-s.done:
		}
		return msg, nil
	case <-s.done:
		return FeedMessage{}, s.endErr
	case <-ctx.Done():
		return FeedMessage{}, ctx.Err()
	}
}

// commit records a message Next is handing over: an event's seq is the last
// handed over (LastSeq), and data ends a run of failures, where a refusal
// told to the caller (replay_limited) does not.
func (s *Stream) commit(msg FeedMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if msg.Op == "event" && msg.Seq != nil {
		s.lastSeq, s.hasLast = *msg.Seq, true
	}
	if msg.Op != "error" {
		s.failures = 0
	}
}

// run is the stream's goroutine: the connections, one after another, until
// an error ends the stream, Close runs or the stream's context ends.
func (s *Stream) run() {
	err := s.drive()
	s.drop("the stream ended")
	switch {
	case s.isClosed():
		err = ErrStreamClosed
	case s.ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		// The context given to Stream ended: the stream is closed, said
		// without wrapping the context's error, which a caller polling Next
		// with deadlines would take for its own (the #166 review's S1).
		err = fmt.Errorf("%w: the context given to Stream ended (%s)", ErrStreamClosed, s.ctx.Err().Error())
	}
	s.endErr = err
	close(s.done)
}

func (s *Stream) drive() error {
	for {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		c, err := s.connect()
		if err == nil && c == nil {
			return ErrStreamClosed
		}
		if err == nil {
			err = s.session(c)
			s.drop("reconnecting")
		}
		var r *reconnect
		if !errors.As(err, &r) {
			return err
		}
		if !r.atOnce {
			if err := s.wait(r.cause); err != nil {
				return err
			}
		}
	}
}

// session reads one connection until it ends: a *reconnect, or an error that
// ends the stream.
func (s *Stream) session(c *feedConn) error {
	for {
		var it item
		select {
		case it = <-c.items:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
		msg, ok, err := s.handle(c, it)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if err := s.handOver(msg); err != nil {
			return err
		}
		if msg.Op == "error" && msg.Code == "replay_limited" {
			if err := s.afterRefusal(c, msg); err != nil {
				return err
			}
		}
	}
}

// handOver gives msg to Next, waiting as long as the caller takes, then for
// Next to have recorded it (commit), so the next event is deduped against it.
func (s *Stream) handOver(msg FeedMessage) error {
	select {
	case s.out <- msg:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	select {
	case <-s.taken:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

// drop ends the current connection, if any.
func (s *Stream) drop(reason string) {
	s.mu.Lock()
	c := s.cur
	s.cur = nil
	s.mu.Unlock()
	if c != nil {
		c.end(reason)
	}
}

func (s *Stream) connect() (*feedConn, error) {
	dctx, cancel := context.WithTimeout(s.ctx, s.openTimeout)
	ws, resp, err := websocket.Dial(dctx, s.url, &websocket.DialOptions{
		HTTPClient:      s.hc,
		HTTPHeader:      s.header(),
		CompressionMode: websocket.CompressionDisabled,
	})
	cancel()
	if err != nil {
		if s.ctx.Err() != nil {
			return nil, s.ctx.Err()
		}
		if certFailed(err) {
			// Retrying cannot fix a certificate this client cannot verify:
			// say so rather than reconnect without end.
			return nil, &StreamError{Kind: ErrConfiguration, Err: err,
				Message: fmt.Sprintf("the live feed's TLS certificate could not be verified (%v); check the system's CA certificates, or the HTTP client's TLS settings", err)}
		}
		if resp != nil && resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
			return nil, &StreamError{Kind: ErrConfiguration, Code: strconv.Itoa(resp.StatusCode), Err: err,
				Message: fmt.Sprintf("the live feed refused the connection with HTTP %d: check the base URL and the key (%s)", resp.StatusCode, s.url)}
		}
		return nil, &reconnect{cause: err}
	}
	// Snapshots and batches can be large; the feed bounds them, the client does not.
	ws.SetReadLimit(-1)
	s.mu.Lock()
	limit := s.maxBuffered
	s.mu.Unlock()
	cctx, ccancel := context.WithCancel(context.Background())
	c := &feedConn{ws: ws, ctx: cctx, cancel: ccancel, items: make(chan item, limit+3), max: limit,
		readDone: make(chan struct{})}
	c.lastHeard.Store(time.Now().UnixNano())
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		c.end("closed by the client")
		return nil, ErrStreamClosed
	}
	s.cur = c
	s.mu.Unlock()
	s.connSent, s.connSubscribed = false, false
	go c.read()
	c.awaitHello(s.openTimeout)
	return c, nil
}

// handle reads one item of the connection: a message to hand over (ok), an
// error that ends the connection (a *reconnect) or the stream, or nothing.
func (s *Stream) handle(c *feedConn, it item) (FeedMessage, bool, error) {
	switch it.kind {
	case itemStale:
		cause := it.text
		if cause == "" {
			cause = "no message for two heartbeats"
		}
		return FeedMessage{}, false, &reconnect{cause: errors.New(cause)}
	case itemOverflow:
		return FeedMessage{}, false, &reconnect{cause: fmt.Errorf("more than %d messages not yet read", s.maxBuffered)}
	case itemUnreadable:
		return FeedMessage{}, false, &StreamError{Kind: ErrUnreadable,
			Message: fmt.Sprintf("the live feed sent a message this client cannot read: %q", it.text)}
	case itemClose:
		return FeedMessage{}, false, s.closedWith(it)
	}
	msg, env := it.msg, it.env
	switch msg.Op {
	case "hello":
		s.mu.Lock()
		h := msg
		s.hello = &h
		s.mu.Unlock()
		if !s.connSent {
			s.sendSubscribe(c)
			s.connSent = true
			every := streamHeartbeatDefault
			if f, ok := floatField(env, "heartbeat_seconds"); ok && f > 0 {
				every = time.Duration(f * float64(time.Second))
			}
			c.heartbeat(every)
		}
		// The first connection subscribes from now (the subscribe above
		// carries no resume_from); a later one, before any event, from this
		// seq.
		s.mu.Lock()
		if !s.hasLast && !s.hasFloor && msg.Seq != nil {
			s.floor, s.hasFloor = *msg.Seq, true
		}
		s.mu.Unlock()
	case "subscribed":
		s.connSubscribed = true
		s.mu.Lock()
		m := msg
		s.subscribed = &m
		// A connection that works ends a run of failures.
		s.failures = 0
		s.worked = true
		s.limitedSince = time.Time{}
		s.mu.Unlock()
	case "event":
		if out, ok := s.event(msg, env); ok {
			return out, true, nil
		}
	case "snapshot":
		return msg, true, nil
	case "resync":
		// What came before head cannot be replayed: resume past it.
		if head, ok := intField(env, "head"); ok {
			s.raiseFloor(head)
		}
		return msg, true, nil
	case "reconnect":
		// The notice's seq is this connection's position: trusted only once
		// its subscription ran, else it is the hello's head, past events
		// never delivered.
		if resume, ok := intField(env, "resume_from"); ok && s.connSubscribed {
			s.raiseFloor(resume)
		}
		return FeedMessage{}, false, &reconnect{atOnce: true, cause: errors.New("reconnect notice")}
	case "error":
		return s.serverError(c, msg, env)
	}
	// pong, and messages this version does not know.
	return FeedMessage{}, false, nil
}

var (
	resumeFromRE = regexp.MustCompile(`resume_from=(\d+)`)
	inSecondsRE  = regexp.MustCompile(`in (\d+) seconds`)
	lostTopicRE  = regexp.MustCompile(`^topic (\w+) needs`)
)

// Close codes reconnecting cannot fix; every other end reconnects: the codes
// the feed says to reconnect on (4000 its age limit or a lost registration,
// 4009 a slow reader, 1001 a restart, 1011 a server error) and a connection
// dropped without a close frame.
var fatalCloses = map[websocket.StatusCode]error{
	4001: ErrAuthentication,
	4003: ErrForbiddenPlan,
	4008: ErrForbiddenPlan,
	4029: ErrAuthentication,
	4400: ErrInvalidRequest,
	1009: ErrInvalidRequest,
}

// Error codes that end the stream: the subscription cannot run as it is.
var fatalErrors = map[string]error{
	"unauthorized":         ErrAuthentication,
	"lookup_rate_limited":  ErrAuthentication,
	"plan_no_feed":         ErrForbiddenPlan,
	"connection_limit":     ErrForbiddenPlan,
	"venue_blocked":        ErrBlocked,
	"invalid_subscription": ErrInvalidRequest,
	"unknown_op":           ErrInvalidRequest,
	"bad_message":          ErrInvalidRequest,
}

// Error codes that end the stream when they answer a connection's first
// subscribe: nothing runs on it. topic_not_in_plan later is a topic a plan
// change took away, and the others go on.
var firstSubscribeFatal = map[string]error{
	"topic_not_in_plan": ErrForbiddenPlan,
	"unknown_plan":      ErrForbiddenPlan,
	"unknown_topic":     ErrInvalidRequest,
}

// Error codes after which the server closes the connection: reconnect.
var reconnectErrors = map[string]bool{"slow_consumer": true, "connection_expired": true, "internal": true}

func (s *Stream) closedWith(it item) error {
	if s.isClosed() {
		return ErrStreamClosed
	}
	// A close reason's seq is this connection's position: trusted only once
	// its subscription ran (a refused or unread subscribe leaves it at the
	// hello's head, past events never delivered).
	if m := resumeFromRE.FindStringSubmatch(it.reason); m != nil && s.connSubscribed {
		if n, err := strconv.ParseInt(m[1], 10, 64); err == nil {
			s.raiseFloor(n)
		}
	}
	if it.code == 4008 && s.limitRetry() {
		return &reconnect{cause: it.err}
	}
	if kind, ok := fatalCloses[it.code]; ok {
		return &StreamError{Kind: kind, Code: strconv.Itoa(int(it.code)), Err: it.err,
			Message: fmt.Sprintf("the live feed closed the connection (%d): %s", it.code, it.reason)}
	}
	return &reconnect{cause: it.err}
}

func (s *Stream) serverError(c *feedConn, msg FeedMessage, env map[string]json.RawMessage) (FeedMessage, bool, error) {
	code := msg.Code
	text := msg.Message
	if text == "" {
		text = code
	}
	cause := &StreamError{Kind: ErrInvalidRequest, Code: code, Message: text}
	if code == "connection_limit" && s.limitRetry() {
		return FeedMessage{}, false, &reconnect{cause: cause}
	}
	kind, fatal := fatalErrors[code]
	if !fatal && !s.connSubscribed {
		kind, fatal = firstSubscribeFatal[code]
	}
	if fatal {
		docs, _ := stringField(env, "docs_url")
		upgrade, _ := stringField(env, "upgrade_url")
		return FeedMessage{}, false, &StreamError{Kind: kind, Code: code, Message: text, DocsURL: docs, UpgradeURL: upgrade}
	}
	switch {
	case code == "replay_limited":
		// Told before the wait, which can last most of an hour: the message
		// names it. Once handed over, afterRefusal counts it toward
		// MaxReconnects, waits, and subscribes again.
		return msg, true, nil
	case code == "not_ready":
		// No wait is named: the failure backoff, with jitter, so a new
		// instance's clients do not come back in lockstep.
		if err := s.wait(cause); err != nil {
			return FeedMessage{}, false, err
		}
		s.sendSubscribe(c)
		return FeedMessage{}, false, nil
	case reconnectErrors[code]:
		return FeedMessage{}, false, &reconnect{cause: cause}
	case code == "topic_not_in_plan":
		// The server dropped the topic and kept the others: the next
		// connection subscribes without it.
		if m := lostTopicRE.FindStringSubmatch(text); m != nil {
			s.mu.Lock()
			if len(s.topics) > 1 {
				kept := s.topics[:0:0]
				for _, t := range s.topics {
					if t != m[1] {
						kept = append(kept, t)
					}
				}
				s.topics = kept
			}
			s.mu.Unlock()
		}
	}
	// superseded, a topic a plan change took away, and codes this version
	// does not know: the connection goes on, and the caller is told.
	return msg, true, nil
}

// afterRefusal is a replay_limited refusal's sequel, once it was handed
// over: counted toward MaxReconnects, waited out (the wait it names, else a
// second), then the subscription sent again on the same connection.
func (s *Stream) afterRefusal(c *feedConn, msg FeedMessage) error {
	text := msg.Message
	if text == "" {
		text = msg.Code
	}
	s.mu.Lock()
	s.failures++
	failures := s.failures
	s.mu.Unlock()
	if s.maxReconnects != nil && failures > *s.maxReconnects {
		return &StreamError{Kind: ErrGaveUp, Code: "replay_limited",
			Message: fmt.Sprintf("the live feed refused %d replays in a row: %s", failures, text)}
	}
	wait := streamBackoffFirst
	if m := inSecondsRE.FindStringSubmatch(text); m != nil {
		if n, err := strconv.Atoi(m[1]); err == nil {
			wait = time.Duration(n) * time.Second
		}
	}
	if err := s.pause(wait); err != nil {
		return err
	}
	s.sendSubscribe(c)
	return nil
}

// wait counts a failed connection and waits before the next, or gives up
// once MaxReconnects is spent.
func (s *Stream) wait(cause error) error {
	s.mu.Lock()
	s.failures++
	failures := s.failures
	s.mu.Unlock()
	if s.maxReconnects != nil && failures > *s.maxReconnects {
		return &StreamError{Kind: ErrGaveUp, Err: cause,
			Message: fmt.Sprintf("the live feed did not answer after %d tries: %v", failures, cause)}
	}
	// backoffFirst doubling (1, 2, 4, 8, 16 s), never past backoffMax (30 s).
	delay := s.backoffMax
	if failures <= 30 {
		if d := s.backoffFirst << (failures - 1); d < delay {
			delay = d
		}
	}
	return s.pause(time.Duration(float64(delay) * (0.5 + 0.5*s.jitter())))
}

// pause waits d under the stream's context: Close or the end of Stream's
// context cuts it short, a caller's Next never does.
func (s *Stream) pause(d time.Duration) error {
	if s.sleep != nil {
		if err := s.sleep(s.ctx, d); err != nil {
			return err
		}
		return s.ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *Stream) raiseFloor(seq int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.hasFloor || seq > s.floor {
		s.floor, s.hasFloor = seq, true
	}
}

// limitRetry says whether a connection limit is tried again: on a reconnect,
// for streamLimitRetry after the first refusal, as the stream's own
// connection that moved can still count.
func (s *Stream) limitRetry() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.worked {
		return false
	}
	now := s.now()
	if s.limitedSince.IsZero() {
		s.limitedSince = now
	}
	return now.Sub(s.limitedSince) < streamLimitRetry
}

func (s *Stream) sendSubscribe(c *feedConn) {
	s.mu.Lock()
	msg := map[string]any{"op": "subscribe", "topics": append([]string(nil), s.topics...)}
	for k, v := range s.sub {
		msg[k] = v
	}
	if resume, ok := s.resumeFromLocked(); ok {
		msg["resume_from"] = resume
	}
	s.mu.Unlock()
	data, err := json.Marshal(msg)
	if err != nil {
		return
	}
	// A failed write ends the connection, whose close says what comes next.
	_ = c.write(data)
}

// event applies the seq and trade rules to an event: what to hand over, if
// anything.
func (s *Stream) event(msg FeedMessage, env map[string]json.RawMessage) (FeedMessage, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if msg.Seq != nil && s.hasLast && *msg.Seq <= s.lastSeq {
		return FeedMessage{}, false
	}
	// An event dropped below moves LastSeq at once, as in Python and
	// TypeScript; one handed over moves it once Next has it (commit).
	dropped := func() (FeedMessage, bool) {
		if msg.Seq != nil {
			s.lastSeq, s.hasLast = *msg.Seq, true
		}
		return FeedMessage{}, false
	}
	var row map[string]json.RawMessage
	if json.Unmarshal(msg.Payload, &row) != nil || row == nil {
		return msg, true
	}
	venue := msg.Venue
	if venue == "" {
		venue, _ = stringField(row, "venue")
	}
	switch msg.Kind {
	case "trade":
		key, ok := identity(venue, row)
		if !ok {
			return msg, true
		}
		if s.seen.has(key) {
			return dropped()
		}
		s.seen.add(key)
	case "trades_batch":
		var fills []json.RawMessage
		if json.Unmarshal(row["fills"], &fills) != nil {
			return msg, true
		}
		fresh := make([]json.RawMessage, 0, len(fills))
		for _, f := range fills {
			var fill map[string]json.RawMessage
			key, ok := "", false
			if json.Unmarshal(f, &fill) == nil {
				key, ok = identity(venue, fill)
			}
			if ok && s.seen.has(key) {
				continue
			}
			if ok {
				s.seen.add(key)
			}
			fresh = append(fresh, f)
		}
		if len(fresh) == 0 {
			return dropped()
		}
		if len(fresh) != len(fills) {
			row["fills"], _ = json.Marshal(fresh)
			row["count"], _ = json.Marshal(len(fresh))
			payload, err := json.Marshal(row)
			if err != nil {
				return msg, true
			}
			env["payload"] = payload
			raw, err := json.Marshal(env)
			if err != nil {
				return msg, true
			}
			msg.Payload, msg.Raw = payload, raw
		}
	case "trade_withdrawn":
		if key, ok := identity(venue, row); ok {
			s.seen.remove(key)
		}
	}
	return msg, true
}

// identity is a trade's (venue, tx_hash, log_index), the row's own venue
// first.
func identity(venue string, row map[string]json.RawMessage) (string, bool) {
	tx, ok := stringField(row, "tx_hash")
	if !ok {
		return "", false
	}
	index, ok := intField(row, "log_index")
	if !ok {
		return "", false
	}
	if v, ok := stringField(row, "venue"); ok && v != "" {
		venue = v
	}
	return venue + "|" + strings.ToLower(tx) + "|" + strconv.FormatInt(index, 10), true
}

// tradeSet remembers trade identities, the oldest dropped past its size.
type tradeSet struct {
	size  int
	order *list.List
	keys  map[string]*list.Element
}

func newTradeSet(size int) *tradeSet {
	return &tradeSet{size: size, order: list.New(), keys: map[string]*list.Element{}}
}

func (t *tradeSet) has(key string) bool { _, ok := t.keys[key]; return ok }

func (t *tradeSet) add(key string) {
	t.keys[key] = t.order.PushBack(key)
	if t.order.Len() > t.size {
		oldest := t.order.Front()
		t.order.Remove(oldest)
		delete(t.keys, oldest.Value.(string))
	}
}

func (t *tradeSet) remove(key string) {
	if e, ok := t.keys[key]; ok {
		t.order.Remove(e)
		delete(t.keys, key)
	}
}

type itemKind int

const (
	itemMessage itemKind = iota
	itemUnreadable
	itemClose
	itemStale
	itemOverflow
)

type item struct {
	kind   itemKind
	msg    FeedMessage
	env    map[string]json.RawMessage
	text   string
	code   websocket.StatusCode
	reason string
	err    error
}

// feedConn is one connection: a goroutine reads it into items as messages
// arrive, so the heartbeat sees the server even while the caller is busy.
type feedConn struct {
	ws        *websocket.Conn
	ctx       context.Context
	cancel    context.CancelFunc
	items     chan item
	max       int
	readDone  chan struct{} // closed when read returns
	helloSeen atomic.Bool
	writeMu   sync.Mutex
	lastHeard atomic.Int64
	endOnce   sync.Once
}

func (c *feedConn) read() {
	defer close(c.readDone)
	for {
		_, data, err := c.ws.Read(c.ctx)
		if err != nil {
			it := item{kind: itemClose, code: websocket.CloseStatus(err), err: err}
			var ce websocket.CloseError
			if errors.As(err, &ce) {
				it.reason = ce.Reason
			}
			c.items <- it
			return
		}
		c.lastHeard.Store(time.Now().UnixNano())
		if len(c.items) >= c.max {
			// The caller fell behind: stop reading, hand it what is held,
			// then reconnect from the last seq handed over.
			c.items <- item{kind: itemOverflow}
			return
		}
		msg, env, ok := parseFeedMessage(data)
		if !ok {
			text := string(data)
			if len(text) > streamQuoteMax {
				text = text[:streamQuoteMax]
			}
			c.items <- item{kind: itemUnreadable, text: text}
			return
		}
		if msg.Op == "hello" {
			c.helloSeen.Store(true)
		}
		c.items <- item{kind: itemMessage, msg: msg, env: env}
	}
}

// awaitHello bounds the wait for the first hello: a connection that upgrades
// and then says nothing is stale after d, as one whose heartbeats stop (the
// #166 review's N1), where the heartbeat itself starts only at hello.
func (c *feedConn) awaitHello(d time.Duration) {
	go func() {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
		}
		if !c.helloSeen.Load() {
			select {
			case c.items <- item{kind: itemStale, text: fmt.Sprintf("no hello in %v", d)}:
			default:
			}
		}
	}()
}

// heartbeat pings every period and, when nothing came for two, says the
// connection is stale, even with no close (a sleep, a NAT timeout).
func (c *feedConn) heartbeat(every time.Duration) {
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-c.ctx.Done():
				return
			case <-t.C:
			}
			if time.Since(time.Unix(0, c.lastHeard.Load())) > 2*every {
				select {
				case c.items <- item{kind: itemStale}:
				default:
				}
				return
			}
			_ = c.write([]byte(`{"op":"ping"}`))
		}
	}()
}

func (c *feedConn) write(data []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	ctx, cancel := context.WithTimeout(c.ctx, streamWriteTimeout)
	defer cancel()
	return c.ws.Write(ctx, websocket.MessageText, data)
}

// end closes the connection with a close frame, in the background (the
// handshake waits for the server), then stops its goroutines.
func (c *feedConn) end(reason string) {
	c.endOnce.Do(func() {
		go func() {
			_ = c.ws.Close(websocket.StatusNormalClosure, reason)
			c.cancel()
		}()
	})
}

// parseFeedMessage reads one server message: a JSON object with a string op.
func parseFeedMessage(data []byte) (FeedMessage, map[string]json.RawMessage, bool) {
	var env map[string]json.RawMessage
	if json.Unmarshal(data, &env) != nil || env == nil {
		return FeedMessage{}, nil, false
	}
	op, ok := stringField(env, "op")
	if !ok {
		return FeedMessage{}, nil, false
	}
	msg := FeedMessage{Op: op, Raw: append(json.RawMessage(nil), data...)}
	if seq, ok := intField(env, "seq"); ok {
		msg.Seq = &seq
	}
	msg.Topic, _ = stringField(env, "topic")
	msg.Kind, _ = stringField(env, "kind")
	msg.Venue, _ = stringField(env, "venue")
	msg.MarketID, _ = stringField(env, "market_id")
	msg.EventID, _ = stringField(env, "event_id")
	msg.Code, _ = stringField(env, "code")
	msg.Message, _ = stringField(env, "message")
	if p, ok := env["payload"]; ok {
		msg.Payload = p
	}
	return msg, env, true
}

func stringField(env map[string]json.RawMessage, name string) (string, bool) {
	var v string
	if raw, ok := env[name]; !ok || json.Unmarshal(raw, &v) != nil {
		return "", false
	}
	return v, true
}

func intField(env map[string]json.RawMessage, name string) (int64, bool) {
	raw, ok := env[name]
	if !ok {
		return 0, false
	}
	var n json.Number
	if json.Unmarshal(raw, &n) != nil {
		return 0, false
	}
	v, err := n.Int64()
	return v, err == nil
}

func floatField(env map[string]json.RawMessage, name string) (float64, bool) {
	var v float64
	if raw, ok := env[name]; !ok || json.Unmarshal(raw, &v) != nil {
		return 0, false
	}
	return v, true
}

// certFailed says whether opening the connection failed on certificate
// verification.
func certFailed(err error) bool {
	var unknown x509.UnknownAuthorityError
	var invalid x509.CertificateInvalidError
	var host x509.HostnameError
	var verify *tls.CertificateVerificationError
	return errors.As(err, &unknown) || errors.As(err, &invalid) || errors.As(err, &host) || errors.As(err, &verify)
}
