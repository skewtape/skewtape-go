package skewtape

import (
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/skewtape/skewtape-go/generated"
)

// TestSmoke is the release smoke test (ARCHITECTURE 12) against a deployment:
// /v1/venues, one matched event, then one page of its fills. While the
// deployment has published no matched event yet, the list must still answer
// 200, and one page of markets stands in as the data read. It runs only
// when SKEWTAPE_SMOKE_BASE_URL names the deployment (production, as the
// release runs it), with a key of a plan that reads fills (Builder or Pro) in
// SKEWTAPE_API_KEY; otherwise it is skipped.
func TestSmoke(t *testing.T) {
	base := os.Getenv("SKEWTAPE_SMOKE_BASE_URL")
	if base == "" {
		t.Skip("SKEWTAPE_SMOKE_BASE_URL is not set")
	}
	c, err := New(WithBaseURL(base))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	venues, err := c.ListVenuesWithResponse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if venues.StatusCode() != http.StatusOK || venues.JSON200 == nil || len(venues.JSON200.Data) == 0 {
		t.Fatalf("GET /v1/venues: %d %s", venues.StatusCode(), venues.Body)
	}

	one := generated.Limit(1)
	events, err := c.ListMatchedEventsWithResponse(ctx, &generated.ListMatchedEventsParams{Limit: &one})
	if err != nil {
		t.Fatal(err)
	}
	if events.StatusCode() != http.StatusOK || events.JSON200 == nil || len(events.JSON200.Data) > 1 {
		t.Fatalf("GET /v1/matched_events?limit=1: %d %s", events.StatusCode(), events.Body)
	}
	if len(events.JSON200.Data) == 0 {
		markets, err := c.ListMarketsWithResponse(ctx, &generated.ListMarketsParams{Limit: &one})
		if err != nil {
			t.Fatal(err)
		}
		if markets.StatusCode() != http.StatusOK || markets.JSON200 == nil || len(markets.JSON200.Data) != 1 {
			t.Fatalf("GET /v1/markets?limit=1: %d %s", markets.StatusCode(), markets.Body)
		}
		t.Logf("%d venues; no matched event published yet, so one page of markets read instead", len(venues.JSON200.Data))
		return
	}
	id := events.JSON200.Data[0].EventId
	event, err := c.GetMatchedEventWithResponse(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if event.StatusCode() != http.StatusOK || event.JSON200 == nil || event.JSON200.EventId != id {
		t.Fatalf("GET /v1/matched_events/%s: %d %s", id, event.StatusCode(), event.Body)
	}

	to := time.Now().UTC()
	fills, err := c.ListFillsWithResponse(ctx, &generated.ListFillsParams{EventId: &id, From: to.AddDate(0, 0, -7), To: to, Limit: &one})
	if err != nil {
		t.Fatal(err)
	}
	if fills.StatusCode() != http.StatusOK || fills.JSON200 == nil {
		t.Fatalf("GET /v1/fills?event_id=%s: %d %s", id, fills.StatusCode(), fills.Body)
	}
	t.Logf("%d venues; event %s; %d fills in its last 7 days on the first page", len(venues.JSON200.Data), id, len(fills.JSON200.Data))
}
