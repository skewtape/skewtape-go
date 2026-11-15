# Skewtape Go SDK (beta)

The Go client for the [Skewtape API](https://docs.skewtape.com): prediction market data across venues, with markets matched across them.

**Beta, and generated.** The calls and types in `generated/` are generated from the API's OpenAPI spec by [oapi-codegen](https://github.com/oapi-codegen/oapi-codegen) v2.4.1 in client mode; nobody edits them, and the next release may change them. `client.go` is the thin hand-written part: the API key, a `User-Agent`, and retries.

## Install

```bash
go get github.com/skewtape/skewtape-go
```

Go 1.24 or later.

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

**Retries.** A GET the API answers 429 with the error code `rate_limited` (or with no error envelope, as a proxy's 429) is retried up to 3 times, after the response's `Retry-After` in seconds, or one second without it, as the Python and TypeScript SDKs do. A wait longer than 30 seconds is not waited for. Any other answer comes back at once: a `quota_exceeded` 429 (the month's quota returns at `resets_at`, so retrying cannot help), a 5xx, and a request that gets no answer. `WithMaxRetries` and `WithMaxRetryWait` change the count and the longest wait; `WithHTTPClient` and `WithBaseURL` the rest.

**What each request gets** is decided by Skewtape's data policy, per venue: a row may come with fields withheld (`blocked` and `block_reason_code` say why) or be left out. See [Data rights and geoblocking](https://docs.skewtape.com/rights).

**The live feed** is a WebSocket at `wss://api.skewtape.com/v1/feed`, not a generated call: open it with a WebSocket library and send your key in the `X-API-Key` header of the upgrade request. See [Live feed](https://docs.skewtape.com/feed).

## Versions

The major and minor follow the API's version; the patch is the SDK's own. A release is a tag of this repository, which `go get` resolves through the module proxy. `skewtape.Version` is sent in the `User-Agent`.

## For maintainers

The generated client is staged in the tape repository (`sdk/go`) and regenerated there from the public spec (`scripts/sdk-generate-go-rust.sh`); `scripts/sdk-check-go-rust.sh` fails on any hand edit in `generated/`. `go test ./...` runs the client's tests, among them `TestDecodesTheSharedTestdata`, which decodes each response in `testdata/` (the goldens every Skewtape SDK runs against); `TestSmoke` runs against a deployment when `SKEWTAPE_SMOKE_BASE_URL` and `SKEWTAPE_API_KEY` are set.

## Licence

MIT, copyright 2026 Blockbrainers SAS (Skewtape): see [LICENSE](LICENSE).
