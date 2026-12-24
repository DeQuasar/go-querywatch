package querywatch

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestCooldownDedupWorsenAndRingUpdate(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	var emitted []Alert
	d := New(Config{
		Threshold: 3,
		SlowOp:    50 * time.Millisecond,
		MaxAlerts: 10,
		Cooldown:  time.Minute,
		Now:       func() time.Time { return now },
		OnAlert:   func(a Alert) { emitted = append(emitted, a) },
	})

	run := func(count int, slow time.Duration) []Alert {
		tr := d.NewTracker()
		defer tr.Release()
		for range count {
			tr.Record("ListIssues", time.Millisecond)
		}
		if slow > 0 {
			tr.Record("SlowOp", slow)
		}
		return tr.Finish("GET /api/needs-you")
	}

	if got := run(5, 0); len(got) != 1 || got[0].Occurrences != 1 || got[0].MaxCount != 5 {
		t.Fatalf("first emit = %+v", got)
	}
	now = now.Add(10 * time.Second)
	if got := run(5, 0); len(got) != 0 {
		t.Fatalf("repeat within cooldown should suppress, got %+v", got)
	}
	snap := d.Snapshot()
	if snap.TotalAlerts != 2 || len(snap.Alerts) != 1 || snap.Alerts[0].Occurrences != 2 {
		t.Fatalf("expected 1 in-place ring entry with TotalAlerts=2, got total=%d alerts=%+v", snap.TotalAlerts, snap.Alerts)
	}
	now = now.Add(10 * time.Second)
	if got := run(8, 0); len(got) != 1 || got[0].MaxCount != 8 || got[0].Occurrences != 3 {
		t.Fatalf("worsened count should re-emit, got %+v", got)
	}
	now = now.Add(time.Minute)
	if got := run(5, 0); len(got) != 1 || got[0].MaxCount != 8 || got[0].Occurrences != 4 {
		t.Fatalf("post-cooldown should re-emit, got %+v", got)
	}
	if got := run(0, 60*time.Millisecond); len(got) != 1 {
		t.Fatalf("slow first emit = %+v", got)
	}
	now = now.Add(5 * time.Second)
	if got := run(0, 55*time.Millisecond); len(got) != 0 {
		t.Fatalf("non-worsened slow should suppress, got %+v", got)
	}
	now = now.Add(5 * time.Second)
	if got := run(0, 90*time.Millisecond); len(got) != 1 {
		t.Fatalf("worsened slow should re-emit, got %+v", got)
	}
	if len(emitted) != 5 {
		t.Fatalf("OnAlert called %d times, want 5", len(emitted))
	}
}

func TestDedupCapEviction(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	d := New(Config{
		Threshold: 2,
		MaxAlerts: 10,
		Cooldown:  time.Hour,
		Now:       func() time.Time { return now },
	})

	for i := range maxDedupKeys + 10 {
		tr := d.NewTracker()
		op := fmt.Sprintf("Op%d", i)
		tr.Record(op, time.Millisecond)
		tr.Record(op, time.Millisecond)
		tr.Finish("GET /api/evict")
		tr.Release()
	}

	d.mu.Lock()
	gotLen := len(d.dedup)
	_, hasOldest := d.dedup[alertKey{kind: KindNPlusOne, route: "GET /api/evict", op: "Op0"}]
	_, hasNewest := d.dedup[alertKey{kind: KindNPlusOne, route: "GET /api/evict", op: fmt.Sprintf("Op%d", maxDedupKeys+9)}]
	d.mu.Unlock()

	if gotLen != maxDedupKeys {
		t.Fatalf("dedup map size = %d, want %d", gotLen, maxDedupKeys)
	}
	if hasOldest || !hasNewest {
		t.Fatalf("eviction mismatch: hasOldest=%v hasNewest=%v", hasOldest, hasNewest)
	}
}

func TestTrackerReleasePoolReuseAndConcurrency(t *testing.T) {
	d := New(Config{Threshold: 10})
	tr := d.NewTracker()
	ctx := WithTracker(context.Background(), tr)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			Record(ctx, "OpA", time.Millisecond)
			tr.Release()
		}()
	}
	wg.Wait()
	tr2 := d.NewTracker()
	defer tr2.Release()
	if len(tr2.counts) != 0 {
		t.Fatalf("reused tracker kept stale counts: %+v", tr2.counts)
	}
}

func TestDetectorResetClearsRingAndDedup(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	d := New(Config{
		Threshold: 2,
		MaxAlerts: 5,
		Cooldown:  time.Hour,
		Now:       func() time.Time { return now },
	})
	fire := func() []Alert {
		tr := d.NewTracker()
		defer tr.Release()
		tr.Record("ListIssues", time.Millisecond)
		tr.Record("ListIssues", time.Millisecond)
		return tr.Finish("GET /api/plans")
	}
	if got := fire(); len(got) != 1 {
		t.Fatalf("first fire = %+v", got)
	}
	if got := fire(); len(got) != 0 {
		t.Fatalf("expected cooldown suppress, got %+v", got)
	}
	d.Reset()
	if snap := d.Snapshot(); snap.TotalAlerts != 0 || len(snap.Alerts) != 0 {
		t.Fatalf("after Reset snap = %+v", snap)
	}
	if got := fire(); len(got) != 1 {
		t.Fatalf("after Reset same key should re-emit immediately, got %+v", got)
	}
}
