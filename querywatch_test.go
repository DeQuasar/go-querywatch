package querywatch

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestDetectorThresholdDedupAndNoOp(t *testing.T) {
	Record(context.Background(), "ListIssues", time.Millisecond)

	var seen []Alert
	d := New(Config{
		Threshold: 3,
		SlowOp:    50 * time.Millisecond,
		MaxAlerts: 2,
		OnAlert:   func(a Alert) { seen = append(seen, a) },
	})
	tr := d.NewTracker()
	ctx := WithTracker(context.Background(), tr)

	for range 5 {
		Record(ctx, "ListIssues", time.Millisecond)
	}
	Record(ctx, "GetPlan", 2*time.Millisecond)
	Record(ctx, "SlowOp", 75*time.Millisecond)
	emitted := tr.Finish("GET /api/plans")
	if len(emitted) != 2 {
		t.Fatalf("emitted = %+v, want 2 alerts (1 n+1, 1 slow)", emitted)
	}
	if emitted[0].Kind != KindNPlusOne || emitted[0].Op != "ListIssues" || emitted[0].Count != 5 || emitted[0].Route != "GET /api/plans" {
		t.Fatalf("unexpected n+1 alert: %+v", emitted[0])
	}
	if emitted[1].Kind != KindSlow || emitted[1].Op != "SlowOp" || emitted[1].DurationMs < 75 {
		t.Fatalf("unexpected slow alert: %+v", emitted[1])
	}
	if again := tr.Finish("GET /api/plans"); again != nil {
		t.Fatalf("second Finish emitted %+v, want nil", again)
	}
	if len(seen) != 2 {
		t.Fatalf("OnAlert called %d times, want 2", len(seen))
	}
}

func TestDetectorRingEvictionAndConcurrency(t *testing.T) {
	d := New(Config{Threshold: 2, MaxAlerts: 3})
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tr := d.NewTracker()
			ctx := WithTracker(context.Background(), tr)
			Record(ctx, fmt.Sprintf("Op%d", i), time.Millisecond)
			Record(ctx, fmt.Sprintf("Op%d", i), time.Millisecond)
			tr.Finish("GET /api/test")
		}(i)
	}
	wg.Wait()
	snap := d.Snapshot()
	if snap.TotalAlerts != 10 {
		t.Fatalf("TotalAlerts = %d, want 10", snap.TotalAlerts)
	}
	if len(snap.Alerts) != 3 {
		t.Fatalf("len(Alerts) = %d, want 3 (bounded ring)", len(snap.Alerts))
	}
}

func TestMiddlewareUsesRouteFnAndSanitizes(t *testing.T) {
	d := New(Config{Threshold: 2})
	h := d.Middleware(
		func(*http.Request) string { return "GET /api/items/{id}" },
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			Record(r.Context(), "GetItem", time.Millisecond)
			Record(r.Context(), "GetItem", time.Millisecond)
			Record(r.Context(), "SELECT * FROM secrets WHERE token='x'", time.Millisecond)
			Record(r.Context(), "SELECT * FROM secrets WHERE token='y'", time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}),
	)
	req := httptest.NewRequest(http.MethodGet, "/api/items/123?secret=abc", nil)
	h.ServeHTTP(httptest.NewRecorder(), req)
	snap := d.Snapshot()
	if len(snap.Alerts) != 2 {
		t.Fatalf("got %d alerts, want 2: %+v", len(snap.Alerts), snap.Alerts)
	}
	for _, a := range snap.Alerts {
		if a.Route != "GET /api/items/{id}" {
			t.Fatalf("route leaked raw path/query: %q", a.Route)
		}
		if a.Op != "GetItem" && a.Op != "other" {
			t.Fatalf("unsanitized op leaked: %q", a.Op)
		}
	}
}
