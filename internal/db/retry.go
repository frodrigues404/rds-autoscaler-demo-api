package db

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Transient reports whether err is worth retrying on a fresh connection: the
// database was unreachable, restarting, failing over or briefly read-only. A
// statement timeout or a bad query is not transient: retrying would only add
// load.
func Transient(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "57P01", // admin_shutdown: the instance is restarting (class change, failover)
			"57P02", // crash_shutdown
			"57P03", // cannot_connect_now: starting up
			"53300", // too_many_connections
			"40001", // serialization_failure
			"40P01", // deadlock_detected
			"25006": // read_only_sql_transaction: connected to the old primary
			return true
		}
		return len(pgErr.Code) == 5 && pgErr.Code[:2] == "08" // connection exceptions
	}
	return ConnectionLost(err)
}

// ConnectionLost reports whether err means the connection itself failed, so
// the other pooled connections are probably dead too (they point to the old
// primary after a failover).
func ConnectionLost(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "57P01", "57P02", "57P03", "25006":
			return true
		}
		return len(pgErr.Code) == 5 && pgErr.Code[:2] == "08"
	}
	var connectErr *pgconn.ConnectError
	var netErr net.Error
	return errors.As(err, &connectErr) ||
		errors.As(err, &netErr) ||
		errors.Is(err, context.DeadlineExceeded) || // the attempt timed out on a silent socket
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EPIPE) ||
		pgconn.SafeToRetry(err)
}

// StatementTimeout reports whether the server cancelled the query because it
// ran longer than statement_timeout.
func StatementTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "57014"
}

// Backoff is a capped exponential backoff with full jitter.
type Backoff struct {
	Base, Max time.Duration
}

// Delay returns the wait before the given retry (1 for the first retry).
func (b Backoff) Delay(retry int) time.Duration {
	d := b.Base << min(retry-1, 16)
	if d <= 0 || d > b.Max {
		d = b.Max
	}
	return rand.N(d) + 1
}

// Retry runs fn until it succeeds, fails with an error that is not
// transient, or ctx ends. Each attempt gets its own timeout, so a request
// never hangs on a socket to a primary that is gone. It returns the number of
// attempts made.
func Retry(ctx context.Context, attemptTimeout time.Duration, b Backoff, onTransient func(error), fn func(context.Context) error) (int, error) {
	for attempt := 1; ; attempt++ {
		actx, cancel := context.WithTimeout(ctx, attemptTimeout)
		err := fn(actx)
		cancel()
		if err == nil {
			return attempt, nil
		}
		if ctx.Err() != nil {
			// The request itself ran out of time or the client left.
			return attempt, errors.Join(err, ctx.Err())
		}
		if !Transient(err) {
			return attempt, err
		}
		if onTransient != nil {
			onTransient(err)
		}
		select {
		case <-time.After(b.Delay(attempt)):
		case <-ctx.Done():
			return attempt, errors.Join(err, ctx.Err())
		}
	}
}
