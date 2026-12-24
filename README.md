# go-querywatch

Zero-dependency Go library for detecting per-request N+1 and slow database operations, with cooldown deduplication, bounded ring storage, an async sink, HTTP snapshot/reset handlers, and an optional `pgx/v5` tracer submodule.

## Install

```sh
go get github.com/DeQuasar/go-querywatch@latest
```

Optional `pgx/v5` tracer adapter (kept in a separate submodule so the root module stays stdlib-only):

```sh
go get github.com/DeQuasar/go-querywatch/pgxwatch@latest
```

## Quickstart

```go
qw := querywatch.New(querywatch.Config{
	Threshold: 5,
	SlowOp:    100 * time.Millisecond,
	MaxAlerts: 50,
	Cooldown:  time.Minute,
	OnAlert: func(a querywatch.Alert) {
		slog.Warn("query alert", "kind", a.Kind, "route", a.Route, "op", a.Op, "count", a.Count, "durationMs", a.DurationMs)
	},
})

// Wrap your HTTP mux:
handler := qw.Middleware(func(r *http.Request) string {
	return r.Method + " " + r.Pattern
}, mux)

// Record any operation (no-op when no tracker is attached):
querywatch.Record(ctx, "ListItems", took)
```

## HTTP handlers

Protect these with your own auth middleware before exposing them:

```go
mux.HandleFunc("GET /admin/querywatch", qw.SnapshotHandler())
mux.HandleFunc("POST /admin/querywatch/reset", qw.ResetHandler())
```

## Async sink

```go
sink := querywatch.NewAsyncSink(querywatch.SinkConfig{
	QueueSize: 256,
	Write:     persistAlert,
	OnError:   func(err error) { slog.Warn("querywatch sink", "err", err) },
})
defer sink.CloseWithTimeout(2 * time.Second)
```

## `pgx/v5` tracer

```go
tracer := pgxwatch.New(time.Now)
cfg.ConnConfig.Tracer = tracer
```

`pgxwatch.QueryOp(sql)` extracts a bounded `VERB[:table]` label (`SELECT:lists`, `INSERT:events`, `UPDATE:chores`, etc.) without retaining literals or parameters.

## License

MIT
