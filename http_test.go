package querywatch

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSnapshotAndResetHandlers(t *testing.T) {
	now := time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC)
	d := New(Config{Threshold: 2, Now: func() time.Time { return now }})
	tr := d.NewTracker()
	tr.Record("SELECT:items", time.Millisecond)
	tr.Record("SELECT:items", time.Millisecond)
	tr.Finish("GET /items")
	tr.Release()

	rec := httptest.NewRecorder()
	d.SnapshotHandler()(rec, httptest.NewRequest(http.MethodPost, "/querywatch", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST snapshot = %d, want 405", rec.Code)
	}

	rec = httptest.NewRecorder()
	d.SnapshotHandler()(rec, httptest.NewRequest(http.MethodGet, "/querywatch", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET snapshot = %d, want 200", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	var snap Snapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if snap.TotalAlerts != 1 || len(snap.Alerts) != 1 || snap.Alerts[0].Op != "SELECT:items" {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	rec = httptest.NewRecorder()
	d.ResetHandler()(rec, httptest.NewRequest(http.MethodGet, "/querywatch/reset", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET reset = %d, want 405", rec.Code)
	}

	rec = httptest.NewRecorder()
	d.ResetHandler()(rec, httptest.NewRequest(http.MethodPost, "/querywatch/reset", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("POST reset = %d, want 204", rec.Code)
	}
	if got := d.Snapshot(); got.TotalAlerts != 0 || len(got.Alerts) != 0 {
		t.Fatalf("after reset = %+v", got)
	}
}
