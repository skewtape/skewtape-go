# skewtape Go SDK (beta)

The Go client for the [skewtape API](https://docs.skewtape.com): prediction market data across venues, with markets matched across them.

**Beta, and generated.** The calls and types in `generated/` are generated from the API's OpenAPI spec by [oapi-codegen](https://github.com/oapi-codegen/oapi-codegen) v2.4.1 in client mode; nobody edits them, and the next release may change them. `client.go`, `list.go` and `stream.go` are the hand-written part: the API key, a `User-Agent`, retries, lists across pages, and the live feed.

## Install

```bash
go get github.com/skewtape/skewtape-go
```

Go 1.24 or later.

## Upgrade from 0.1.11 or earlier

From a date the [changelog](https://docs.skewtape.com/changelog) gives, skewtape serves Polymarket US fills, whose `side` is `unknown`: the venue publishes no side. Every version of this module decodes such a fill as it was sent, and a fee formula it does not name, such as `cent_bucket_bps` (Myriad's order book), the same way, so nothing breaks at run time. v0.1.12 adds the constant `generated.Unknown`. Give a `switch` on a fill's side a `default` case:

```bash
go get github.com/skewtape/skewtape-go@latest
```

## Use

```go
package main

import (
	"context"
	"fmt"
	"log"

	skewtape "github.com/skewtape/skewtape-go"
	"github.com/skewtape/skewtape-go/generated"
)

func main() {
	c, err := skewtape.New() // the key from SKEWTAPE_API_KEY, or skewtape.WithAPIKey(...)
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()

	venues, err := c.ListVenuesWithResponse(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for _, v := range venues.JSON200.Data {
		fmt.Println(v.Key)
	}

	limit := generated.Limit(5)
	events, err := c.ListMatchedEventsWithResponse(ctx, &generated.ListMatchedEventsParams{Limit: &limit})
	if err != nil {
		log.Fatal(err)
	}
	if events.JSON200 == nil {
		log.Fatalf("%d: %s", events.StatusCode(), events.Body)
	}
	for _, e := range events.JSON200.Data {
		fmt.Println(e.EventId, e.QuestionCanonical)
	}
}
```

Each call returns the decoded body for its status (`JSON200`, `JSON400`, `JSON401`, `JSON403`, `JSON404`, `JSON429`, ...), with `StatusCode()` and the raw `Body`. An error body is the API's error envelope: `error.code`, `error.message` and `error.docs_url` say what happened and what to do.

**Lists, two ways.** The plain call works as it always has: one generated call reads one page, and its `Limit` is that page's size (100 by default, 1,000 at most), so `Limit` 5 above is five events in one call. The answer's `NextCursor` leads to the next page: pass it back as `Cursor`. The other way is `skewtape.List` (from v0.1.13), which runs a call page after page and hands over the items, as the lists of the Python and TypeScript SDKs do. `skewtape.WithLimit(n)` is the most items the list returns: reading stops once they are in hand, and each call asks for no more than what is left, so a limit of up to 1,000 is one call. Without it the list is every item, a page a call, each against your plan's monthly calls. `skewtape.WithPageSize(n)` (1 to 1,000, 100 by default) is how many items one call asks for: it changes the number of calls, never the items. `skewtape.First` reads the first item in one call.

```go
page := func(ctx context.Context, cursor *string, size int) ([]generated.Market, *string, error) {
	resp, err := c.ListMarketsWithResponse(ctx, &generated.ListMarketsParams{Limit: &size, Cursor: cursor})
	if err != nil {
		return nil, nil, err
	}
	if resp.JSON200 == nil {
		return nil, nil, fmt.Errorf("%d: %s", resp.StatusCode(), resp.Body)
	}
	return resp.JSON200.Data, resp.JSON200.NextCursor, nil
}
for m, err := range skewtape.List(ctx, page, skewtape.WithLimit(2)) { // two markets, one call
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(m.MarketId)
}
```

**Retries.** A GET the API answers 429 with the error code `rate_limited` (or with no error envelope, as a proxy's 429), or answers 503, is retried up to 3 times in all, after the response's `Retry-After` in seconds, or one second without it, as the Python and TypeScript SDKs do. The API answers 503 when it could not reach its database for a moment (a restart), so the key was neither accepted nor refused; after the retries the 503 comes back, its envelope in `JSON503`. A wait longer than 30 seconds is not waited for. Any other answer comes back at once: a `quota_exceeded` 429 (the month's quota returns at `resets_at`, so retrying cannot help), another 5xx, the download link's POST (each link given is logged against your account), and a request that gets no answer. `WithMaxRetries` and `WithMaxRetryWait` change the count and the longest wait; `WithHTTPClient` and `WithBaseURL` the rest.

**What each request gets** is decided by skewtape's data policy, per venue: a row may come with fields withheld (`blocked` and `block_reason_code` say why) or be left out. See [Data rights and geoblocking](https://docs.skewtape.com/rights).

**Values the API adds later.** An enum is a string type with constants: `generated.FillSide` has `generated.Buy`, `generated.Sell` and `generated.Unknown`, the side of a trade whose venue publishes none. A value this version has no constant for decodes as that string and encodes back unchanged, so it never fails a call. Give a `switch` on such a field a `default` case.

## Live feed

`c.Stream(ctx, skewtape.StreamOptions{Topics: ...})` reads the [live feed](https://docs.skewtape.com/feed) (Builder and Pro) and reconnects by itself: it resumes from the last event it gave you, so nothing is missed or given twice, waits longer after each failed connection (1 second doubling to 30, with jitter), and drops a trade it already gave you, by `(venue, tx_hash, log_index)`. It gives you the server's messages: `event`, `snapshot`, `resync`, and the errors that leave the connection running. An error reconnecting cannot fix (a bad key, a plan without the feed or the topic, a certificate it cannot verify) ends it with a `*skewtape.StreamError`; `errors.Is(err, skewtape.ErrAuthentication)` and the other kinds say which.

```go
st, err := c.Stream(ctx, skewtape.StreamOptions{Topics: []string{"trades"}, Venues: []string{"limitless"}})
if err != nil {
	log.Fatal(err)
}
defer st.Close()
for msg, err := range st.Messages(ctx) {
	if err != nil {
		log.Fatal(err)
	}
	if msg.Op == "event" && msg.Kind == "trade" {
		var fill struct {
			MarketID string  `json:"market_id"`
			Price    float64 `json:"price"`
			SizeRaw  int64   `json:"size_raw"`
		}
		if err := json.Unmarshal(msg.Payload, &fill); err == nil {
			fmt.Println(fill.MarketID, fill.Price, fill.SizeRaw)
		}
	}
}
```

The `ctx` given to `Stream` is the stream's own: it connects, waits between connections and reads under it, in a goroutine of its own, until that `ctx` ends or `st.Close()` runs. `st.Next(ctx)` gives one message at a time instead of the loop; its `ctx` bounds only that call's wait for a message, so a short deadline loses nothing and cuts no wait short. Tell your own deadline by your own `ctx.Err()`: no error that ends the stream is a context error, so anything else `Next` returns is the stream's end (`ErrStreamClosed` once `Close` ran or the `Stream` context ended, a `*skewtape.StreamError` otherwise). `st.ResumeFrom()` is where the stream would resume: keep it, and pass it as `StreamOptions.ResumeFrom` to go on later from there (`st.LastSeq()` is the last event's seq only). Before the first event it resumes from where the first connection started, so a quiet stream misses nothing across a deploy either. If the account resumes more often than its plan allows, the feed refuses with `replay_limited`: the stream gives you that error, which says how long the wait is, then waits and subscribes again. It pings the server every heartbeat and reconnects when a connection goes silent, and if your loop falls 10,000 messages behind, it reconnects from the last seq it gave you rather than hold more. A topic your plan no longer covers is told once as an error and left out when it reconnects; the other topics go on. The key goes in the upgrade's `X-API-Key` header and is never printed: formatting the client or the stream does not show it. `st.Close()` ends it, a wait included, from any goroutine.

## Versions

The major and minor follow the API's version; the patch is the SDK's own. A release is a tag of this repository, which `go get` resolves through the module proxy. `skewtape.Version` is sent in the `User-Agent`.

## For maintainers

The generated client is staged in the tape repository (`sdk/go`) and regenerated there from the public spec (`scripts/sdk-generate-go-rust.sh`); `scripts/sdk-check-go-rust.sh` fails on any hand edit in `generated/`. `go test ./...` runs the client's tests, among them `TestDecodesTheSharedTestdata`, which decodes each response in `testdata/` (the goldens every skewtape SDK runs against); `TestSmoke` runs against a deployment when `SKEWTAPE_SMOKE_BASE_URL` and `SKEWTAPE_API_KEY` are set.

## Licence

MIT, copyright 2026 Blockbrainers SAS (skewtape): see [LICENSE](LICENSE).
