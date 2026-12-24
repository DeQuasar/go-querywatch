package pgxwatch

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/DeQuasar/go-querywatch"
)

func TestQueryOpExtractsBoundedLabel(t *testing.T) {
	cases := map[string]string{
		"SELECT id, name FROM lists WHERE id = $1":                "SELECT:lists",
		"/* tag */ SELECT * FROM \"public.Users\" WHERE email=$1": "SELECT:public.users",
		"INSERT INTO events (a, b) VALUES ($1, $2)":               "INSERT:events",
		"UPDATE ONLY chores SET done = true WHERE id = $1":        "UPDATE:chores",
		"DELETE FROM tokens WHERE token = 'secret'":               "DELETE:tokens",
		"WITH cte AS (SELECT 1) SELECT * FROM cte":                "WITH",
		"BEGIN":                                                   "BEGIN",
		"-- only a comment":                                       "other",
		"EXPLAIN SELECT * FROM users":                             "other",
	}
	for sql, want := range cases {
		if got := QueryOp(sql); got != want {
			t.Errorf("QueryOp(%q) = %q, want %q", sql, got, want)
		}
	}
}

func TestTracerRecordsPerRequestAndBatch(t *testing.T) {
	now := time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC)
	d := querywatch.New(querywatch.Config{
		Threshold: 3,
		SlowOp:    50 * time.Millisecond,
		Now:       func() time.Time { return now },
	})
	tr := d.NewTracker()
	defer tr.Release()
	ctx := querywatch.WithTracker(context.Background(), tr)

	tracer := New(func() time.Time { return now })
	for range 2 {
		c := tracer.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT id FROM lists WHERE id = $1"})
		now = now.Add(60 * time.Millisecond)
		tracer.TraceQueryEnd(c, nil, pgx.TraceQueryEndData{})
	}
	tracer.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{SQL: "SELECT id FROM lists WHERE id = $1"})

	alerts := tr.Finish("GET /lists")
	if len(alerts) != 2 {
		t.Fatalf("alerts = %+v, want 2 (1 n+1, 1 slow)", alerts)
	}
	if alerts[0].Kind != querywatch.KindNPlusOne || alerts[0].Op != "SELECT:lists" || alerts[0].Count != 3 {
		t.Fatalf("unexpected n+1 alert: %+v", alerts[0])
	}
	if alerts[1].Kind != querywatch.KindSlow || alerts[1].Op != "SELECT:lists" || alerts[1].DurationMs != 60 {
		t.Fatalf("unexpected slow alert: %+v", alerts[1])
	}
}
