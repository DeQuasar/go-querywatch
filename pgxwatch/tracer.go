// Package pgxwatch adapts pgx/v5 query and batch tracing to querywatch.
package pgxwatch

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/DeQuasar/go-querywatch"
)

type traceKey struct{}

type trace struct {
	op    string
	start time.Time
}

// Tracer implements pgx.QueryTracer and pgx.BatchTracer, reporting queries to a
// request's querywatch.Tracker when present in ctx.
type Tracer struct {
	now func() time.Time
}

// New returns a Tracer using now to measure query durations (defaults to time.Now).
func New(now func() time.Time) *Tracer {
	if now == nil {
		now = time.Now
	}
	return &Tracer{now: now}
}

func (t *Tracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if querywatch.FromContext(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, traceKey{}, trace{
		op:    QueryOp(d.SQL),
		start: t.now(),
	})
}

func (t *Tracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	tr, ok := ctx.Value(traceKey{}).(trace)
	if !ok {
		return
	}
	querywatch.Record(ctx, tr.op, t.now().Sub(tr.start))
}

func (t *Tracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

func (t *Tracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, d pgx.TraceBatchQueryData) {
	if querywatch.FromContext(ctx) == nil {
		return
	}
	querywatch.Record(ctx, QueryOp(d.SQL), 0)
}

func (t *Tracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// QueryOp extracts a bounded verb[:table] label from SQL without retaining literals or parameters.
func QueryOp(sql string) string {
	tokens := scanSQLTokens(sql, 8)
	if len(tokens) == 0 {
		return "other"
	}
	verb := strings.ToUpper(tokens[0])
	switch verb {
	case "SELECT", "DELETE":
		for i := 1; i+1 < len(tokens); i++ {
			if strings.EqualFold(tokens[i], "FROM") {
				if tbl := cleanIdent(tokens[i+1]); tbl != "" {
					return verb + ":" + tbl
				}
				break
			}
		}
		return verb
	case "INSERT":
		for i := 1; i+1 < len(tokens); i++ {
			if strings.EqualFold(tokens[i], "INTO") {
				if tbl := cleanIdent(tokens[i+1]); tbl != "" {
					return verb + ":" + tbl
				}
				break
			}
		}
		return verb
	case "UPDATE":
		if len(tokens) > 1 {
			idx := 1
			if strings.EqualFold(tokens[idx], "ONLY") && idx+1 < len(tokens) {
				idx++
			}
			if tbl := cleanIdent(tokens[idx]); tbl != "" {
				return verb + ":" + tbl
			}
		}
		return verb
	case "WITH", "BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "SET", "RESET", "LISTEN", "NOTIFY", "LOCK":
		return verb
	default:
		return "other"
	}
}

func scanSQLTokens(sql string, limit int) []string {
	out := make([]string, 0, limit)
	i, n := 0, len(sql)
	for i < n && len(out) < limit {
		c := sql[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == ',' || c == ';' {
			i++
			continue
		}
		if c == '-' && i+1 < n && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			i += 2
			for i+1 < n && !(sql[i] == '*' && sql[i+1] == '/') {
				i++
			}
			i += 2
			continue
		}
		if c == '(' || c == ')' || c == '\'' || c == '$' {
			break
		}
		start := i
		for i < n && sql[i] != ' ' && sql[i] != '\t' && sql[i] != '\n' && sql[i] != '\r' && sql[i] != '(' && sql[i] != ')' && sql[i] != ',' && sql[i] != ';' {
			i++
		}
		out = append(out, sql[start:i])
	}
	return out
}

func cleanIdent(raw string) string {
	s := strings.ToLower(strings.Trim(raw, `"`))
	if s == "" || len(s) > 48 {
		return ""
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '.') {
			return ""
		}
	}
	return s
}
