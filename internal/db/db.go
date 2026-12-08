// Package db opens a PostgreSQL pool tuned to survive a Multi-AZ failover
// and runs queries with retries on transient errors.
package db

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"orders-api/internal/obs"
)

var tracer = otel.Tracer("orders-api/db")

// Config holds the pool settings.
type Config struct {
	URL      string
	MaxConns int32
	// StatementTimeout is the server side limit of every query, unless a
	// query sets its own.
	StatementTimeout time.Duration
	// ConnectTimeout bounds each connection attempt, including the DNS
	// lookup, so a dead endpoint fails fast and the next attempt can reach
	// the new primary.
	ConnectTimeout time.Duration
}

// DB is the pool plus the retry policy and its counters.
type DB struct {
	Pool    *pgxpool.Pool
	Backoff Backoff
	log     *slog.Logger

	lastReset atomic.Int64
	retries   atomic.Int64
	resets    atomic.Int64

	serverMu sync.Mutex
	server   string // address of the server that last answered the probe
}

// Open creates the pool. It does not wait for the database: the first query
// connects, with retries.
func Open(ctx context.Context, cfg Config, log *slog.Logger) (*DB, error) {
	pc, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	pc.MaxConns = cfg.MaxConns
	pc.MinConns = 2
	// Connections are recycled regularly, so none outlives a failover for long.
	pc.MaxConnLifetime = 5 * time.Minute
	pc.MaxConnLifetimeJitter = 30 * time.Second
	pc.MaxConnIdleTime = time.Minute
	pc.HealthCheckPeriod = 5 * time.Second

	cc := pc.ConnConfig
	cc.ConnectTimeout = cfg.ConnectTimeout
	// TCP keepalives detect a primary that vanished without closing the
	// socket (the usual case in a failover) in about 25 seconds.
	dialer := &net.Dialer{
		Timeout:         cfg.ConnectTimeout,
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 10 * time.Second, Interval: 5 * time.Second, Count: 3},
	}
	cc.DialFunc = dialer.DialContext
	cc.RuntimeParams["application_name"] = "orders-api"
	cc.RuntimeParams["statement_timeout"] = strconv.FormatInt(cfg.StatementTimeout.Milliseconds(), 10)
	cc.RuntimeParams["idle_in_transaction_session_timeout"] = "10000"
	// One span per query, under the span of the attempt that ran it.
	cc.Tracer = otelpgx.NewTracer(otelpgx.WithTrimSQLInSpanName(), otelpgx.WithDisableConnectionDetailsInAttributes(),
		otelpgx.WithDisableAcquireTracer())

	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, err
	}
	obs.RegisterPool(pool)
	return &DB{
		Pool:    pool,
		Backoff: Backoff{Base: 100 * time.Millisecond, Max: 2 * time.Second},
		log:     log,
	}, nil
}

// Close closes the pool.
func (d *DB) Close() { d.Pool.Close() }

// Do runs fn with retries on transient errors. attemptTimeout must be longer
// than the statement timeout fn runs with, so the server cancels a slow query
// (not retried) before the attempt gives up on the connection (retried).
// Each attempt is a span, so a trace shows the failed attempts, their error
// and the one that succeeded.
func (d *DB) Do(ctx context.Context, attemptTimeout time.Duration, fn func(context.Context) error) (int, error) {
	n := 0
	return Retry(ctx, attemptTimeout, d.Backoff, d.transient, func(ctx context.Context) error {
		n++
		ctx, span := tracer.Start(ctx, "db.attempt", trace.WithAttributes(attribute.Int("db.attempt", n)))
		defer span.End()
		err := fn(ctx)
		result := "ok"
		switch {
		case err == nil || errors.Is(err, pgx.ErrNoRows):
		case Transient(err):
			result = "transient"
			span.SetStatus(codes.Error, "transient: will retry")
			span.RecordError(err)
			span.SetAttributes(attribute.String("db.retry_reason", reason(err)))
		default:
			result = "error"
			span.SetStatus(codes.Error, err.Error())
			span.RecordError(err)
		}
		obs.DBAttempts.WithLabelValues(result).Inc()
		return err
	})
}

// reason names the cause of a retry for metrics and traces.
func reason(err error) string {
	var pgErr *pgconn.PgError
	switch {
	case errors.As(err, &pgErr):
		return pgErr.Code
	case errors.Is(err, context.DeadlineExceeded):
		return "attempt_timeout"
	default:
		return "connection_lost"
	}
}

func (d *DB) transient(err error) {
	d.retries.Add(1)
	obs.DBRetries.WithLabelValues(reason(err)).Inc()
	d.lostConnection(err)
}

// lostConnection resets the pool when err means the connection itself
// failed. After a failover every idle connection points to the old primary:
// dropping them all at once avoids failing once per connection. At most once
// every 5 seconds, so a burst of errors does not keep emptying the pool.
func (d *DB) lostConnection(err error) {
	if !ConnectionLost(err) {
		return
	}
	now := time.Now().UnixNano()
	last := d.lastReset.Load()
	if now-last < int64(5*time.Second) || !d.lastReset.CompareAndSwap(last, now) {
		return
	}
	d.resets.Add(1)
	obs.PoolResets.Inc()
	d.log.Warn("connection lost, resetting the pool", "error", err.Error())
	d.Pool.Reset()
}

// Probe checks the database every interval through the pool, without
// retries: db_up says whether it answers and db_server_info which server
// does. A failure also resets the pool, so it recovers even without traffic.
func (d *DB) Probe(ctx context.Context, interval time.Duration) {
	// A parent that is not sampled keeps the probe queries out of the
	// traces (one every few seconds would bury the requests).
	ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1},
	}))
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		pctx, cancel := context.WithTimeout(ctx, interval)
		var addr string
		err := d.Pool.QueryRow(pctx, "SELECT coalesce(host(inet_server_addr()), 'local')").Scan(&addr)
		cancel()
		if ctx.Err() != nil {
			return
		}
		d.serverMu.Lock()
		prev := d.server
		if err != nil {
			obs.DBUp.Set(0)
			d.lostConnection(err)
		} else {
			obs.DBUp.Set(1)
			if addr != prev {
				if prev != "" {
					obs.DBServer.DeleteLabelValues(prev)
					d.log.Warn("database server changed", "from", prev, "to", addr)
				}
				obs.DBServer.WithLabelValues(addr).Set(1)
				d.server = addr
			}
		}
		d.serverMu.Unlock()
		select {
		case <-t.C:
		case <-ctx.Done():
			return
		}
	}
}

// Stats is a snapshot of the pool and retry counters.
type Stats struct {
	Retries      int64 `json:"retries"`
	PoolResets   int64 `json:"pool_resets"`
	TotalConns   int32 `json:"total_conns"`
	IdleConns    int32 `json:"idle_conns"`
	AcquireConns int32 `json:"acquired_conns"`
	MaxConns     int32 `json:"max_conns"`
}

// Stats returns the current counters.
func (d *DB) Stats() Stats {
	s := d.Pool.Stat()
	return Stats{
		Retries:      d.retries.Load(),
		PoolResets:   d.resets.Load(),
		TotalConns:   s.TotalConns(),
		IdleConns:    s.IdleConns(),
		AcquireConns: s.AcquiredConns(),
		MaxConns:     s.MaxConns(),
	}
}
