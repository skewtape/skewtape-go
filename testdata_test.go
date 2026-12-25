package skewtape

import (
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

// testdata is the shared goldens every SDK's tests read (the docs pages'
// sample responses, kept valid against the API's types by tape's
// TestSDKTestdataMatchesTheSpec): testdata/ in the SDK repository, where
// the release mirrors them, or sdk/testdata when this package is staged
// in tape.
func testdata(t *testing.T) string {
	t.Helper()
	for _, dir := range []string{"testdata", filepath.Join("..", "testdata")} {
		if _, err := os.Stat(filepath.Join(dir, "venues.json")); err == nil {
			return dir
		}
	}
	t.Fatal("no testdata: neither testdata/ nor ../testdata holds the shared goldens")
	return ""
}

// TestDecodesTheSharedTestdata serves each shared golden and decodes it
// with the generated client: every body decodes, and encodes back to the
// same JSON, numbers compared as their text (jsonValue), so no field is
// lost or renamed and no integer is rounded. The error envelope decodes
// as a 403 does.
func TestDecodesTheSharedTestdata(t *testing.T) {
	dir := testdata(t)
	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)
	cases := []struct {
		file   string
		status int
		call   func(context.Context, *Client) (int, any, error)
	}{
		{"venues.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListVenuesWithResponse(ctx)
			return status(r, err), r.JSON200, err
		}},
		{"markets.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListMarketsWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"matched_events.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListMatchedEventsWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"matched_event.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.GetMatchedEventWithResponse(ctx, "st_evt_00412")
			return status(r, err), r.JSON200, err
		}},
		{"fills.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListFillsWithResponse(ctx, &generated.ListFillsParams{From: from, To: to})
			return status(r, err), r.JSON200, err
		}},
		{"candles.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListCandlesWithResponse(ctx, &generated.ListCandlesParams{Res: generated.ListCandlesParamsResN1h, From: from, To: to})
			return status(r, err), r.JSON200, err
		}},
		{"resolutions.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListResolutionsWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"resolution_ledger.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListResolutionLedgerWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"resolution_ledger_event.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.GetResolutionLedgerEventWithResponse(ctx, "st_evt_00412")
			return status(r, err), r.JSON200, err
		}},
		{"fees.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListFeesWithResponse(ctx, nil)
			return status(r, err), r.JSON200, err
		}},
		{"quote_context.json", http.StatusOK, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.GetQuoteContextWithResponse(ctx, "st_evt_00412")
			return status(r, err), r.JSON200, err
		}},
		{"error_forbidden_plan.json", http.StatusForbidden, func(ctx context.Context, c *Client) (int, any, error) {
			r, err := c.ListFillsWithResponse(ctx, &generated.ListFillsParams{From: from, To: to})
			return status(r, err), r.JSON403, err
		}},
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	covered := map[string]bool{}
	for _, tc := range cases {
		covered[tc.file] = true
	}
	for _, e := range entries {
		if !covered[e.Name()] {
			t.Errorf("%s/%s has no decode case here: add it", dir, e.Name())
		}
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			body, err := os.ReadFile(filepath.Join(dir, tc.file)) //nolint:gosec // G304: the repository's test data
			if err != nil {
				t.Fatal(err)
			}
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write(body)
			}))
			defer ts.Close()
			c, err := New(WithAPIKey("k"), WithBaseURL(ts.URL), WithMaxRetries(0))
			if err != nil {
				t.Fatal(err)
			}
			code, decoded, err := tc.call(context.Background(), c)
			if err != nil || code != tc.status || reflect.ValueOf(decoded).IsNil() {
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
