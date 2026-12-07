package skewtape

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/skewtape/skewtape-go/generated"
)

// source is a list of n numbers served a page at a time, as the API serves
// one: at most size items from the cursor, and the cursor of the next page
// while items are left. It keeps the size each request asked for. short
// serves that many at most, whatever is asked, as a server that pages
// smaller than asked would. As the API does, it refuses a size outside 1 to
// 1,000; and it refuses to be read past its end over and over, so a list
// that does not stop fails its test where it would spin.
type source struct {
	n, short int
	sizes    []int
	cursors  []string
}

func (s *source) page(_ context.Context, cursor *string, size int) ([]int, *string, error) {
	if size < 1 || size > MaxPageSize {
		return nil, nil, fmt.Errorf("a request for %d items: the API serves 1 to %d", size, MaxPageSize)
	}
	if len(s.sizes) > s.n {
		return nil, nil, fmt.Errorf("request %d of a list of %d: it does not end", len(s.sizes)+1, s.n)
	}
	s.sizes = append(s.sizes, size)
	start := 0
	if cursor == nil {
		s.cursors = append(s.cursors, "")
	} else {
		s.cursors = append(s.cursors, *cursor)
		start, _ = strconv.Atoi(*cursor)
	}
	served := size
	if s.short > 0 {
		served = min(size, s.short)
	}
	end := min(start+served, s.n)
	items := make([]int, 0, end-start)
	for i := start; i < end; i++ {
		items = append(items, i)
	}
	if end < s.n {
		next := strconv.Itoa(end)
		return items, &next, nil
	}
	return items, nil, nil
}

// all ranges over a list and returns its items, failing on an error.
func all[T any](ctx context.Context, t *testing.T, page PageFunc[T], opts ...ListOption) []T {
	t.Helper()
	var out []T
	for item, err := range List(ctx, page, opts...) {
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		out = append(out, item)
	}
	return out
}

func upTo(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func TestListLimitAndPageSize(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name      string
		n, short  int
		opts      []ListOption
		want      int
		wantSizes []int
	}{
		{"limit 2 is two items in one request", 5000, 0, []ListOption{WithLimit(2)}, 2, []int{2}},
		{"limit 250 with pages of 100 is three requests, the last asking 50", 5000, 0, []ListOption{WithLimit(250), WithPageSize(100)}, 250, []int{100, 100, 50}},
		{"a limit alone is one request up to the largest page", 5000, 0, []ListOption{WithLimit(250)}, 250, []int{250}},
		{"the largest page is one request", 5000, 0, []ListOption{WithLimit(MaxPageSize)}, 1000, []int{1000}},
		{"past the largest page: as few requests as it takes", 5000, 0, []ListOption{WithLimit(2500)}, 2500, []int{1000, 1000, 500}},
		{"no limit is every item in default pages", 230, 0, nil, 230, []int{100, 100, 100}},
		{"a page size changes the requests, not the items", 2300, 0, []ListOption{WithPageSize(1000)}, 2300, []int{1000, 1000, 1000}},
		{"a limit past the end stops at the end", 30, 0, []ListOption{WithLimit(100)}, 30, []int{100}},
		{"a limit past the end, in pages", 250, 0, []ListOption{WithLimit(400), WithPageSize(100)}, 250, []int{100, 100, 100}},
		{"a server that pages smaller is asked for what is left", 5000, 40, []ListOption{WithLimit(100)}, 100, []int{100, 60, 20}},
		{"the smallest page size", 3, 0, []ListOption{WithPageSize(1)}, 3, []int{1, 1, 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := &source{n: tc.n, short: tc.short}
			got := all(ctx, t, src.page, tc.opts...)
			if !slices.Equal(got, upTo(tc.want)) {
				t.Errorf("%d items, first %v; want the first %d", len(got), got[:min(len(got), 5)], tc.want)
			}
			if !slices.Equal(src.sizes, tc.wantSizes) {
				t.Errorf("the requests asked for %v, want %v", src.sizes, tc.wantSizes)
			}
		})
	}

	src := &source{n: 5000}
	all(ctx, t, src.page, WithLimit(250), WithPageSize(100))
	if want := []string{"", "100", "200"}; !slices.Equal(src.cursors, want) {
		t.Errorf("cursors %v, want %v", src.cursors, want)
	}
}

func TestListCutsAPageLongerThanAsked(t *testing.T) {
	calls := 0
	generous := func(context.Context, *string, int) ([]int, *string, error) {
		if calls++; calls > 3 {
			return nil, nil, errBoom
		}
		next := "10"
		return upTo(10), &next, nil
	}
	if got := all(context.Background(), t, generous, WithLimit(4)); !slices.Equal(got, upTo(4)) {
		t.Errorf("got %v, want the first four", got)
	}
	if calls != 1 {
		t.Errorf("%d requests, want 1", calls)
	}
}

// An empty cursor is no cursor: Kalshi ends a list with "", the API with
// null.
func TestListEndsOnAnEmptyCursor(t *testing.T) {
	calls := 0
	page := func(context.Context, *string, int) ([]int, *string, error) {
		if calls++; calls > 3 {
			return nil, nil, errBoom
		}
		empty := ""
		return upTo(3), &empty, nil
	}
	if got := all(context.Background(), t, page); !slices.Equal(got, upTo(3)) || calls != 1 {
		t.Errorf("%d items in %d requests, want 3 in 1", len(got), calls)
	}
}

func TestFirstIsOneRequestForOneItem(t *testing.T) {
	ctx := context.Background()
	src := &source{n: 5000}
	item, ok, err := First(ctx, src.page)
	if err != nil || !ok || item != 0 {
		t.Fatalf("First = %d, %v, %v; want 0, true, nil", item, ok, err)
	}
	if !slices.Equal(src.sizes, []int{1}) {
		t.Errorf("the requests asked for %v, want one request for one item", src.sizes)
	}
	empty := &source{}
	if _, ok, err := First(ctx, empty.page); ok || err != nil {
		t.Errorf("First of an empty list = %v, %v; want false, nil", ok, err)
	}
	if !slices.Equal(empty.sizes, []int{1}) {
		t.Errorf("the requests asked for %v, want [1]", empty.sizes)
	}
	failing := func(context.Context, *string, int) ([]int, *string, error) { return nil, nil, errBoom }
	if _, ok, err := First(ctx, failing); ok || !errors.Is(err, errBoom) {
		t.Errorf("First = %v, %v; want the page's error", ok, err)
	}
}

var errBoom = errors.New("boom")

func TestListOptionsItCannotRunWithAreRefusedBeforeAnyRequest(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		opt  ListOption
		want error
	}{
		{"limit 0", WithLimit(0), ErrLimit},
		{"limit -1", WithLimit(-1), ErrLimit},
		{"page size 0", WithPageSize(0), ErrPageSize},
		{"page size -5", WithPageSize(-5), ErrPageSize},
		{"page size 1001", WithPageSize(MaxPageSize + 1), ErrPageSize},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := &source{n: 10}
			n := 0
			for _, err := range List(ctx, src.page, tc.opt) {
				n++
				if !errors.Is(err, tc.want) {
					t.Errorf("error %v, want %v", err, tc.want)
				}
			}
			if n != 1 || len(src.sizes) != 0 {
				t.Errorf("%d yields and %d requests, want the one error and no request", n, len(src.sizes))
			}
		})
	}
}

func TestListEndsOnThePagesErrorAndOnADoneContext(t *testing.T) {
	src := &source{n: 500}
	calls := 0
	page := func(ctx context.Context, cursor *string, size int) ([]int, *string, error) {
		if calls++; calls == 3 {
			return nil, nil, errBoom
		}
		return src.page(ctx, cursor, size)
	}
	var got []int
	var last error
	for item, err := range List(context.Background(), page) {
		if err != nil {
			last = err
			continue
		}
		got = append(got, item)
	}
	if !errors.Is(last, errBoom) || len(got) != 200 || calls != 3 {
		t.Errorf("%d items, %d requests, error %v; want 200 items, 3 requests and the page's error last", len(got), calls, last)
	}

	// A context done between two pages: no request after it.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src = &source{n: 500}
	last = nil
	n := 0
	for _, err := range List(ctx, src.page) {
		if err != nil {
			last = err
			continue
		}
		if n++; n == 100 {
			cancel()
		}
	}
	if !errors.Is(last, context.Canceled) || n != 100 || len(src.sizes) != 1 {
		t.Errorf("%d items, %d requests, error %v; want 100 items, 1 request and context.Canceled", n, len(src.sizes), last)
	}

	// A caller that stops ranging stops the requests.
	src = &source{n: 500}
	for range List(context.Background(), src.page) {
		break
	}
	if len(src.sizes) != 1 {
		t.Errorf("%d requests after a break on the first item, want 1", len(src.sizes))
	}
}

// pagedMarkets serves n markets in the shared golden's shape as the API
// pages them: limit rows from the cursor (100 without one), next_cursor the
// place of the next row, null on the last page; a limit outside 1 to 1,000
// is refused (400). It keeps each request's limit.
type pagedMarkets struct {
	mu     sync.Mutex
	rows   []json.RawMessage
	limits []string
}

func newPagedMarkets(t *testing.T, n int) *pagedMarkets {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(testdata(t), "markets.json"))
	if err != nil {
		t.Fatal(err)
	}
	var golden struct {
		Data []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	s := &pagedMarkets{}
	for i := range n {
		row := golden.Data[0]
		row["market_id"] = fmt.Sprintf("KXMANY-%04d", i)
		b, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		s.rows = append(s.rows, b)
	}
	return s
}

func (s *pagedMarkets) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	s.mu.Lock()
	s.limits = append(s.limits, q.Get("limit"))
	s.mu.Unlock()
	start, _ := strconv.Atoi(q.Get("cursor"))
	size := 100
	if v := q.Get("limit"); v != "" {
		size, _ = strconv.Atoi(v)
	}
	if size < 1 || size > MaxPageSize {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"code":"invalid_request","message":"limit must be between 1 and 1000.","docs_url":"https://docs.skewtape.com/errors#invalid_request","request_id":"r400"}}`))
		return
	}
	end := min(start+size, len(s.rows))
	body := struct {
		Data       []json.RawMessage `json:"data"`
		NextCursor *string           `json:"next_cursor"`
	}{Data: s.rows[start:end]}
	if end < len(s.rows) {
		next := strconv.Itoa(end)
		body.NextCursor = &next
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}

// TestListOverAGeneratedCall runs List over the generated ListMarkets call
// against a server that pages as the API does: limit 2 is two markets in
// one call, limit 250 in pages of 100 is three calls, the last asking 50,
// no limit is every page, and First is one call for one market. The plain
// call beside it is as it was: one page of at most Limit markets, and the
// cursor of the next.
func TestListOverAGeneratedCall(t *testing.T) {
	srv := newPagedMarkets(t, 730)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	c, err := New(WithAPIKey("sk_test"), WithBaseURL(ts.URL))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	markets := func(ctx context.Context, cursor *string, size int) ([]generated.Market, *string, error) {
		resp, err := c.ListMarketsWithResponse(ctx, &generated.ListMarketsParams{Limit: &size, Cursor: cursor})
		if err != nil {
			return nil, nil, err
		}
		if resp.JSON200 == nil {
			return nil, nil, fmt.Errorf("%d: %s", resp.StatusCode(), resp.Body)
		}
		return resp.JSON200.Data, resp.JSON200.NextCursor, nil
	}
	asked := func() []string {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		out := srv.limits
		srv.limits = nil
		return out
	}

	size := 2
	plain, err := c.ListMarketsWithResponse(ctx, &generated.ListMarketsParams{Limit: &size})
	if err != nil || plain.JSON200 == nil {
		t.Fatalf("the plain call: %v", err)
	}
	if n, next := len(plain.JSON200.Data), plain.JSON200.NextCursor; n != 2 || next == nil || *next != "2" {
		t.Errorf("the plain call gave %d markets and the cursor %v, want 2 and the next page's", n, next)
	}
	if got := asked(); !slices.Equal(got, []string{"2"}) {
		t.Errorf("the plain call asked %v, want one call for 2", got)
	}

	two := all(ctx, t, markets, WithLimit(2))
	if len(two) != 2 || two[0].MarketId != "KXMANY-0000" || two[1].MarketId != "KXMANY-0001" {
		t.Errorf("limit 2 gave %d markets", len(two))
	}
	if got := asked(); !slices.Equal(got, []string{"2"}) {
		t.Errorf("limit 2 asked %v, want one call for 2", got)
	}

	if got := all(ctx, t, markets, WithLimit(250), WithPageSize(100)); len(got) != 250 || got[249].MarketId != "KXMANY-0249" {
		t.Errorf("limit 250 gave %d markets", len(got))
	}
	if got := asked(); !slices.Equal(got, []string{"100", "100", "50"}) {
		t.Errorf("limit 250 in pages of 100 asked %v, want 100, 100, 50", got)
	}

	if got := all(ctx, t, markets); len(got) != 730 {
		t.Errorf("no limit gave %d markets, want 730", len(got))
	}
	if got := asked(); len(got) != 8 || slices.ContainsFunc(got, func(v string) bool { return v != "100" }) {
		t.Errorf("no limit asked %v, want eight calls for 100", got)
	}

	first, ok, err := First(ctx, markets)
	if err != nil || !ok || first.MarketId != "KXMANY-0000" {
		t.Errorf("First = %q, %v, %v", first.MarketId, ok, err)
	}
	if got := asked(); !slices.Equal(got, []string{"1"}) {
		t.Errorf("First asked %v, want one call for 1", got)
	}
}
