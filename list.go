package skewtape

import (
	"context"
	"errors"
	"iter"
)

// A generated call reads one page: its Limit is that page's size, and the
// answer's NextCursor leads to the next. List runs a call page after page and
// hands over the items, as the lists of the Python and TypeScript SDKs do.
//
// WithLimit is the most items the list returns. With it, reading stops once
// that many are in hand, and each request asks for no more than what is
// left, so a limit of up to 1,000 is one request. Without it the list is
// every item.
//
// WithPageSize is how many items one request asks for, 1 to 1,000. It
// changes how many requests a list takes, never what it returns. Without it
// a list with no limit asks for 100 at a time, and a list with a limit asks
// for what is left, up to 1,000.

const (
	// MaxPageSize is the largest page the API serves.
	MaxPageSize = 1000
	// DefaultPageSize is how many items a list with no limit asks for at a
	// time when no page size is given: the API's own default.
	DefaultPageSize = 100
)

var (
	// ErrLimit is the error of a list whose WithLimit is below 1. It comes
	// before any request.
	ErrLimit = errors.New("skewtape: the limit is the most items the list returns: 1 or more, or no WithLimit for every item")
	// ErrPageSize is the error of a list whose WithPageSize is not 1 to
	// MaxPageSize. It comes before any request.
	ErrPageSize = errors.New("skewtape: the page size is how many items one request asks for: 1 to 1000")
)

// PageFunc reads one page of a list: at most size items from cursor (nil
// for the first page), and the cursor of the next page, nil on the last. It
// is one generated call:
//
//	func(ctx context.Context, cursor *string, size int) ([]generated.Market, *string, error) {
//		resp, err := c.ListMarketsWithResponse(ctx, &generated.ListMarketsParams{Limit: &size, Cursor: cursor})
//		if err != nil {
//			return nil, nil, err
//		}
//		if resp.JSON200 == nil {
//			return nil, nil, fmt.Errorf("%d: %s", resp.StatusCode(), resp.Body)
//		}
//		return resp.JSON200.Data, resp.JSON200.NextCursor, nil
//	}
type PageFunc[T any] func(ctx context.Context, cursor *string, size int) (items []T, next *string, err error)

type listConfig struct {
	limit, pageSize       int
	hasLimit, hasPageSize bool
}

// ListOption changes how List reads a list.
type ListOption func(*listConfig)

// WithLimit sets the most items the list returns, 1 or more. Reading stops
// once that many are in hand, and each request asks for no more than what
// is left: up to 1,000 is one request.
func WithLimit(n int) ListOption {
	return func(c *listConfig) { c.limit, c.hasLimit = n, true }
}

// WithPageSize sets how many items one request asks for, 1 to MaxPageSize.
// It changes the number of requests, never the items.
func WithPageSize(n int) ListOption {
	return func(c *listConfig) { c.pageSize, c.hasPageSize = n, true }
}

// List returns the items of a paged list, reading each page with page as
// the one before runs out. Nothing is read until the list is ranged over.
// Without WithLimit it is every item; with it, at most that many, in as few
// requests as it takes.
//
//	for m, err := range skewtape.List(ctx, page, skewtape.WithLimit(2)) {
//		if err != nil {
//			log.Fatal(err)
//		}
//		fmt.Println(m.MarketId)
//	}
//
// An error ends the list: page's own, ctx's once it is done, or ErrLimit or
// ErrPageSize for an option the list cannot run with.
func List[T any](ctx context.Context, page PageFunc[T], opts ...ListOption) iter.Seq2[T, error] {
	var cfg listConfig
	for _, o := range opts {
		o(&cfg)
	}
	return func(yield func(T, error) bool) {
		var zero T
		if cfg.hasLimit && cfg.limit < 1 {
			yield(zero, ErrLimit)
			return
		}
		if cfg.hasPageSize && (cfg.pageSize < 1 || cfg.pageSize > MaxPageSize) {
			yield(zero, ErrPageSize)
			return
		}
		left := cfg.limit
		var cursor *string
		for {
			if err := ctx.Err(); err != nil {
				yield(zero, err)
				return
			}
			items, next, err := page(ctx, cursor, cfg.size(left))
			if err != nil {
				yield(zero, err)
				return
			}
			for _, item := range items {
				if !yield(item, nil) {
					return
				}
				if cfg.hasLimit {
					if left--; left == 0 {
						return
					}
				}
			}
			if next == nil || *next == "" {
				return
			}
			cursor = next
		}
	}
}

// size is how many items the next request asks for, with left still to
// return under a limit.
func (c listConfig) size(left int) int {
	if !c.hasLimit {
		if c.hasPageSize {
			return c.pageSize
		}
		return DefaultPageSize
	}
	if c.hasPageSize {
		return min(left, c.pageSize)
	}
	return min(left, MaxPageSize)
}

// First returns the first item of a list: one request, for one item. ok is
// false when the list has none.
func First[T any](ctx context.Context, page PageFunc[T]) (item T, ok bool, err error) {
	for v, err := range List(ctx, page, WithLimit(1)) {
		if err != nil {
			return item, false, err
		}
		return v, true, nil
	}
	return item, false, nil
}
