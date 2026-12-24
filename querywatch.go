// Package querywatch detects per-request N+1 and slow database operations using stdlib only.
package querywatch

import (
	"context"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	KindNPlusOne = "n+1"
	KindSlow     = "slow"

	defaultThreshold = 5
	defaultMaxAlerts = 20
	maxLabelLen      = 64
	maxTrackedOps    = 128
	maxDedupKeys     = 128
	initialOpCap     = 8
)

// Sink receives emitted alerts asynchronously.
type Sink interface {
	Enqueue(Alert) bool
	Dropped() int64
}

// Config configures a Detector.
type Config struct {
	Threshold int
	SlowOp    time.Duration
	MaxAlerts int
	Cooldown  time.Duration
	OnAlert   func(Alert)
	Sink      Sink
	Now       func() time.Time
}

// Alert describes a detected N+1 or slow operation for one route.
type Alert struct {
	At          time.Time `json:"at"`
	FirstSeen   time.Time `json:"firstSeen,omitzero"`
	LastSeen    time.Time `json:"lastSeen,omitzero"`
	Kind        string    `json:"kind"`
	Route       string    `json:"route"`
	Op          string    `json:"op"`
	Count       int       `json:"count,omitempty"`
	MaxCount    int       `json:"maxCount,omitempty"`
	Occurrences int       `json:"occurrences,omitempty"`
	DurationMs  float64   `json:"durationMs,omitempty"`
}

// Snapshot is the bounded view of recent alerts returned by Detector.Snapshot.
type Snapshot struct {
	Threshold     int     `json:"threshold"`
	TotalAlerts   int64   `json:"totalAlerts"`
	DroppedAlerts int64   `json:"droppedAlerts,omitempty"`
	Alerts        []Alert `json:"alerts"`
}

type dedupEntry struct {
	ringIdx   int
	lastEmit  time.Time
	firstSeen time.Time
	lastSeen  time.Time
	maxCount  int
	maxDurMs  float64
	occ       int
}

type alertKey struct {
	kind  string
	route string
	op    string
}

// Detector tracks per-request database operations and keeps a bounded ring of alerts.
type Detector struct {
	threshold int
	slowOp    time.Duration
	cooldown  time.Duration
	onAlert   func(Alert)
	sink      Sink
	now       func() time.Time
	pool      sync.Pool

	mu        sync.Mutex
	ring      []Alert
	head      int
	filled    int
	total     int64
	dedup     map[alertKey]*dedupEntry
	dedupKeys [maxDedupKeys]alertKey
	dedupHead int
	dedupLen  int
}

// New creates a Detector with safe defaults for zero-valued fields.
func New(cfg Config) *Detector {
	threshold := cfg.Threshold
	if threshold < 2 {
		threshold = defaultThreshold
	}
	maxAlerts := cfg.MaxAlerts
	if maxAlerts <= 0 {
		maxAlerts = defaultMaxAlerts
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	d := &Detector{
		threshold: threshold,
		slowOp:    cfg.SlowOp,
		cooldown:  cfg.Cooldown,
		onAlert:   cfg.OnAlert,
		sink:      cfg.Sink,
		now:       now,
		ring:      make([]Alert, maxAlerts),
		dedup:     make(map[alertKey]*dedupEntry),
	}
	d.pool.New = func() any {
		return &Tracker{counts: make(map[string]int, initialOpCap)}
	}
	return d
}

type contextKey struct{}

// Tracker counts operations for a single request.
type Tracker struct {
	detector *Detector

	mu       sync.Mutex
	counts   map[string]int
	slowOps  map[string]float64
	overflow bool
	finished bool
}

// NewTracker acquires a pooled Tracker attached to d.
func (d *Detector) NewTracker() *Tracker {
	if d == nil {
		return nil
	}
	tr := d.pool.Get().(*Tracker)
	tr.mu.Lock()
	tr.detector = d
	clear(tr.counts)
	if len(tr.slowOps) > 0 {
		clear(tr.slowOps)
	}
	tr.overflow = false
	tr.finished = false
	tr.mu.Unlock()
	return tr
}

// Release marks the tracker finished and returns it to the pool unless oversized.
func (tr *Tracker) Release() {
	if tr == nil {
		return
	}
	tr.mu.Lock()
	d := tr.detector
	tr.finished = true
	tr.detector = nil
	countLen := len(tr.counts)
	tr.mu.Unlock()
	if d == nil || countLen > maxTrackedOps {
		return
	}
	d.pool.Put(tr)
}

// WithTracker returns a child context carrying tr.
func WithTracker(ctx context.Context, tr *Tracker) context.Context {
	if tr == nil {
		return ctx
	}
	return context.WithValue(ctx, contextKey{}, tr)
}

// FromContext returns the Tracker stored in ctx, if any.
func FromContext(ctx context.Context) *Tracker {
	if ctx == nil {
		return nil
	}
	tr, _ := ctx.Value(contextKey{}).(*Tracker)
	return tr
}

// Record adds an operation observation to the Tracker in ctx, if present.
func Record(ctx context.Context, op string, took time.Duration) {
	if ctx == nil {
		return
	}
	tr, ok := ctx.Value(contextKey{}).(*Tracker)
	if !ok || tr == nil {
		return
	}
	tr.Record(op, took)
}

// Record adds an operation observation to tr.
func (tr *Tracker) Record(op string, took time.Duration) {
	if tr == nil {
		return
	}
	name := sanitizeOp(op)
	tr.mu.Lock()
	d := tr.detector
	if tr.finished || d == nil {
		tr.mu.Unlock()
		return
	}
	if _, ok := tr.counts[name]; !ok && len(tr.counts) >= maxTrackedOps {
		tr.overflow = true
		tr.mu.Unlock()
		return
	}
	tr.counts[name]++
	if d.slowOp > 0 && took >= d.slowOp {
		ms := roundMs(took)
		if tr.slowOps == nil {
			tr.slowOps = make(map[string]float64, 2)
		}
		if ms > tr.slowOps[name] {
			tr.slowOps[name] = ms
		}
	}
	tr.mu.Unlock()
}

// Finish evaluates recorded operations for route, emits alerts, and closes tr.
func (tr *Tracker) Finish(route string) []Alert {
	if tr == nil {
		return nil
	}
	tr.mu.Lock()
	d := tr.detector
	if tr.finished || d == nil {
		tr.mu.Unlock()
		return nil
	}
	tr.finished = true
	var emitted []Alert
	now := d.now().UTC()
	cleanRoute := sanitizeRoute(route)
	for op, count := range tr.counts {
		if count >= d.threshold {
			emitted = append(emitted, Alert{
				At:    now,
				Kind:  KindNPlusOne,
				Route: cleanRoute,
				Op:    op,
				Count: count,
			})
		}
	}
	for op, ms := range tr.slowOps {
		emitted = append(emitted, Alert{
			At:         now,
			Kind:       KindSlow,
			Route:      cleanRoute,
			Op:         op,
			DurationMs: ms,
		})
	}
	tr.mu.Unlock()

	if len(emitted) == 0 {
		return nil
	}
	if len(emitted) > 1 {
		slices.SortFunc(emitted, func(a, b Alert) int {
			if a.Kind != b.Kind {
				return strings.Compare(a.Kind, b.Kind)
			}
			if a.Count != b.Count {
				return b.Count - a.Count
			}
			return strings.Compare(a.Op, b.Op)
		})
	}
	var notified []Alert
	for _, a := range emitted {
		if stored, emit := d.push(a); emit {
			notified = append(notified, stored)
		}
	}
	return notified
}

// Middleware attaches a Tracker to each request and finishes it with routeFn's label.
func (d *Detector) Middleware(routeFn func(*http.Request) string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr := d.NewTracker()
		defer tr.Release()
		req := r.WithContext(WithTracker(r.Context(), tr))
		next.ServeHTTP(w, req)
		route := "unmatched"
		if routeFn != nil {
			if got := routeFn(req); got != "" {
				route = got
			}
		}
		tr.Finish(route)
	})
}

func (d *Detector) push(a Alert) (Alert, bool) {
	d.mu.Lock()
	d.total++
	if d.cooldown > 0 {
		key := alertKey{kind: a.Kind, route: a.Route, op: a.Op}
		if ent, ok := d.dedup[key]; ok {
			ent.occ++
			ent.lastSeen = a.At
			worsened := (a.Kind == KindNPlusOne && a.Count > ent.maxCount) || (a.Kind == KindSlow && a.DurationMs > ent.maxDurMs)
			if a.Count > ent.maxCount {
				ent.maxCount = a.Count
			}
			if a.DurationMs > ent.maxDurMs {
				ent.maxDurMs = a.DurationMs
			}
			a.FirstSeen = ent.firstSeen
			a.LastSeen = ent.lastSeen
			a.MaxCount = ent.maxCount
			a.Occurrences = ent.occ
			// Update the matching ring slot in place when it still holds this key.
			if ent.ringIdx >= 0 && d.ring[ent.ringIdx].Kind == a.Kind && d.ring[ent.ringIdx].Route == a.Route && d.ring[ent.ringIdx].Op == a.Op {
				d.ring[ent.ringIdx] = a
			} else {
				ent.ringIdx = d.writeRing(a)
			}
			shouldEmit := worsened || a.At.Sub(ent.lastEmit) >= d.cooldown
			if shouldEmit {
				ent.lastEmit = a.At
			}
			cb, sink := d.onAlert, d.sink
			d.mu.Unlock()
			if shouldEmit {
				if cb != nil {
					cb(a)
				}
				if sink != nil {
					sink.Enqueue(a)
				}
			}
			return a, shouldEmit
		}
		if d.dedupLen == maxDedupKeys {
			old := d.dedupKeys[d.dedupHead]
			delete(d.dedup, old)
		} else {
			d.dedupLen++
		}
		d.dedupKeys[d.dedupHead] = key
		d.dedupHead = (d.dedupHead + 1) % maxDedupKeys
		a.FirstSeen = a.At
		a.LastSeen = a.At
		a.MaxCount = a.Count
		a.Occurrences = 1
		idx := d.writeRing(a)
		d.dedup[key] = &dedupEntry{
			ringIdx:   idx,
			lastEmit:  a.At,
			firstSeen: a.At,
			lastSeen:  a.At,
			maxCount:  a.Count,
			maxDurMs:  a.DurationMs,
			occ:       1,
		}
	} else {
		a.FirstSeen = a.At
		a.LastSeen = a.At
		a.MaxCount = a.Count
		a.Occurrences = 1
		d.writeRing(a)
	}
	cb, sink := d.onAlert, d.sink
	d.mu.Unlock()
	if cb != nil {
		cb(a)
	}
	if sink != nil {
		sink.Enqueue(a)
	}
	return a, true
}

func (d *Detector) writeRing(a Alert) int {
	idx := d.head
	d.ring[idx] = a
	d.head = (d.head + 1) % len(d.ring)
	if d.filled < len(d.ring) {
		d.filled++
	}
	return idx
}

// Snapshot returns recent alerts (newest first) along with counters.
func (d *Detector) Snapshot() Snapshot {
	if d == nil {
		return Snapshot{Alerts: []Alert{}}
	}
	d.mu.Lock()
	alerts := make([]Alert, 0, d.filled)
	for i := range d.filled {
		idx := (d.head - 1 - i + len(d.ring)) % len(d.ring)
		alerts = append(alerts, d.ring[idx])
	}
	threshold := d.threshold
	total := d.total
	sink := d.sink
	d.mu.Unlock()
	var dropped int64
	if sink != nil {
		dropped = sink.Dropped()
	}
	return Snapshot{
		Threshold:     threshold,
		TotalAlerts:   total,
		DroppedAlerts: dropped,
		Alerts:        alerts,
	}
}

// Reset clears the alert ring, total counter, and dedup table.
func (d *Detector) Reset() {
	if d == nil {
		return
	}
	d.mu.Lock()
	clear(d.ring)
	d.head = 0
	d.filled = 0
	d.total = 0
	clear(d.dedup)
	clear(d.dedupKeys[:])
	d.dedupHead = 0
	d.dedupLen = 0
	d.mu.Unlock()
}

var validOpChar = func() [256]bool {
	var t [256]bool
	for c := 'a'; c <= 'z'; c++ {
		t[c] = true
	}
	for c := 'A'; c <= 'Z'; c++ {
		t[c] = true
	}
	for c := '0'; c <= '9'; c++ {
		t[c] = true
	}
	for _, c := range []byte{'_', '.', ':', '-', '/'} {
		t[c] = true
	}
	return t
}()

func sanitizeOp(op string) string {
	n := len(op)
	if n == 0 || n > maxLabelLen {
		return "other"
	}
	for i := range n {
		if !validOpChar[op[i]] {
			return "other"
		}
	}
	return op
}

func sanitizeRoute(route string) string {
	n := len(route)
	if n == 0 || n > maxLabelLen*2 {
		return "unmatched"
	}
	for i := range n {
		c := route[i]
		if c < 0x20 || c == 0x7f || c == '\t' || c == '\'' || c == '"' || c == '`' || c == ';' || c == '?' {
			return "unmatched"
		}
	}
	trimmed := strings.TrimSpace(route)
	if trimmed == "" {
		return "unmatched"
	}
	return trimmed
}

func roundMs(d time.Duration) float64 {
	ms := float64(d) / float64(time.Millisecond)
	if math.IsNaN(ms) || math.IsInf(ms, 0) || ms < 0 {
		return 0
	}
	return math.Round(ms*100) / 100
}
