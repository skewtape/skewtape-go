package skewtape

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/skewtape/skewtape-go/generated"
)

// goldens are the API's own responses as tape's handler tests write them
// (internal/server/testdata/golden). In the tape repository they are next
// door; elsewhere the test is skipped.
const goldens = "../../internal/server/testdata/golden"

// TestDecodesTheAPIResponses serves each of tape's golden responses and
// decodes it with the generated client: every route's body decodes, and
// encodes back to the same JSON, numbers compared as their text
// (jsonValue), so no field is lost or renamed and no integer is rounded.
func TestDecodesTheAPIResponses(t *testing.T) {
	if _, err := os.Stat(goldens); err != nil {
		t.Skip("tape's handler goldens are not here")
	}
	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)
	cases := []struct {
		file string
		call func(context.Context, *Client) (int, any, error)
	}{
		{"list_venues.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListVenuesWithResponse(ctx)
			return status(r, err), r.JSON200, err
		}},
		{"list_markets.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListMarketsWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"get_market.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.GetMarketWithResponse(ctx, "polymarket", "0xabc")
			return status(r, err), r.JSON200, err
		}},
		{"list_resolutions.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListResolutionsWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"list_fees.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListFeesWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"list_matched_events.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListMatchedEventsWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"get_matched_event.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.GetMatchedEventWithResponse(ctx, "st_evt_00412")
			return status(r, err), r.JSON200, err
		}},
		{"list_pairs.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListPairsWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"get_pair.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.GetPairWithResponse(ctx, "st_evt_00412")
			return status(r, err), r.JSON200, err
		}},
		{"list_fills.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListFillsWithResponse(ctx, &generated.ListFillsParams{From: from, To: to})
			return status(r, err), r.JSON200, err
		}},
		{"list_candles.json", func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListCandlesWithResponse(ctx, &generated.ListCandlesParams{Res: generated.ListCandlesParamsResN1h, From: from, To: to})
			return status(r, err), r.JSON200, err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			body, err := os.ReadFile(filepath.Join(goldens, tc.file))
			if err != nil {
				t.Fatal(err)
			}
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(body)
			}))
			defer ts.Close()
			c, err := New(WithAPIKey("k"), WithBaseURL(ts.URL))
			if err != nil {
				t.Fatal(err)
			}
			code, decoded, err := tc.call(context.Background(), c)
			if err != nil || code != http.StatusOK || reflect.ValueOf(decoded).IsNil() {
				t.Fatalf("status %d, err %v, decoded %v", code, err, decoded)
			}
			again, err := json.Marshal(decoded)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(jsonValue(t, body), jsonValue(t, again)) {
				t.Fatalf("encodes back differently:\nwant %s\ngot  %s", body, again)
			}
		})
	}
}

// jsonValue decodes b with its numbers kept as their text (json.Number),
// so two values compare as Go writes them: an integer exactly, not rounded
// by a float64 (Standing Rule 5: raw amounts stay exact), and a float as Go
// formats it (1.0 as 1).
func jsonValue(t *testing.T, b []byte) any {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// TestJSONValueKeepsIntegersExact: the golden comparison tells an integer
// from the float64 nearest it, so a raw amount a float64 field rounded does
// not pass; a float64 field whose value is integral encodes as Go wrote it.
func TestJSONValueKeepsIntegersExact(t *testing.T) {
	golden := []byte(`{"raw":9007199254740993}`) // 2^53 + 1
	var asFloat struct {
		Raw float64 `json:"raw"`
	}
	if err := json.Unmarshal(golden, &asFloat); err != nil {
		t.Fatal(err)
	}
	rounded, err := json.Marshal(asFloat)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(jsonValue(t, golden), jsonValue(t, rounded)) {
		t.Fatalf("%s compares equal to %s", golden, rounded)
	}
	whole, err := json.Marshal(struct {
		V float64 `json:"v"`
	}{1})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(jsonValue(t, []byte(`{"v":1}`)), jsonValue(t, whole)) {
		t.Fatalf("{\"v\":1} and %s differ", whole)
	}
}

type statusCoder interface{ StatusCode() int }

func status(r statusCoder, err error) int {
	if err != nil || reflect.ValueOf(r).IsNil() {
		return 0
	}
	return r.StatusCode()
}
