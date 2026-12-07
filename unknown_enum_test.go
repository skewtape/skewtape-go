package skewtape

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/skewtape/skewtape-go/generated"
)

// laterValue is an enum value this version of the module does not name: one
// a later version of the API added.
const laterValue = "a_value_a_later_version_added"

// sharedGolden reads one of the shared goldens as JSON.
func sharedGolden(t *testing.T, file string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(testdata(t), file)) //nolint:gosec // G304: the repository's test data
	if err != nil {
		t.Fatal(err)
	}
	var v map[string]any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// serveJSON answers every request with body under status.
func serveJSON(t *testing.T, status int, body any) *Client {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write(raw)
	}))
	t.Cleanup(ts.Close)
	c, err := New(WithAPIKey("k"), WithBaseURL(ts.URL), WithMaxRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestAFillSideThisVersionDoesNotNameIsKept: the API adds values to its
// enums (a fill's side gained "unknown"). A fills page that carries a side
// this version does not name decodes whole, the value kept as it was sent
// and written back as it came; "unknown" is the named constant.
func TestAFillSideThisVersionDoesNotNameIsKept(t *testing.T) {
	page := sharedGolden(t, "fills.json")
	rows := page["data"].([]any)
	clone := func(side string) map[string]any {
		out := map[string]any{}
		for k, v := range rows[0].(map[string]any) {
			out[k] = v
		}
		out["side"] = side
		return out
	}
	page["data"] = append([]any{clone(laterValue), clone("unknown")}, rows...)

	c := serveJSON(t, http.StatusOK, page)
	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	r, err := c.ListFillsWithResponse(context.Background(), &generated.ListFillsParams{From: from, To: from.Add(24 * time.Hour)})
	if err != nil || r.JSON200 == nil {
		t.Fatalf("the whole page, not an error: status %d, err %v", status(r, err), err)
	}
	got := r.JSON200.Data
	if len(got) != len(rows)+2 {
		t.Fatalf("%d fills, want %d", len(got), len(rows)+2)
	}
	if got[0].Side != generated.FillSide(laterValue) {
		t.Fatalf("side %q, want it kept as %q", got[0].Side, laterValue)
	}
	if got[1].Side != generated.Unknown {
		t.Fatalf("side %q, want the named constant %q", got[1].Side, generated.Unknown)
	}
	if got[2].Side != generated.Buy && got[2].Side != generated.Sell {
		t.Fatalf("side %q of the golden's own first fill", got[2].Side)
	}
	again, err := json.Marshal(got[0])
	if err != nil {
		t.Fatal(err)
	}
	var back map[string]any
	if err := json.Unmarshal(again, &back); err != nil {
		t.Fatal(err)
	}
	if back["side"] != laterValue {
		t.Fatalf("written back as %v, want %q", back["side"], laterValue)
	}
}

// TestAnErrorCodeThisVersionDoesNotNameIsStillTheEnvelope: an error whose
// code a later version added decodes as the envelope, its code kept.
func TestAnErrorCodeThisVersionDoesNotNameIsStillTheEnvelope(t *testing.T) {
	envelope := sharedGolden(t, "error_forbidden_plan.json")
	envelope["error"].(map[string]any)["code"] = laterValue
	c := serveJSON(t, http.StatusForbidden, envelope)
	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	r, err := c.ListFillsWithResponse(context.Background(), &generated.ListFillsParams{From: from, To: from.Add(24 * time.Hour)})
	if err != nil || r.JSON403 == nil {
		t.Fatalf("the envelope was not read: status %d, err %v", status(r, err), err)
	}
	if r.JSON403.Error.Code != generated.ErrorCode(laterValue) {
		t.Fatalf("code %q, want it kept as %q", r.JSON403.Error.Code, laterValue)
	}
}
