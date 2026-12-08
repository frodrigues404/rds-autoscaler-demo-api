package db

import (
	"context"
	"errors"
	"fmt"
	"io"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func pgErr(code string) error { return fmt.Errorf("query: %w", &pgconn.PgError{Code: code}) }

func TestTransient(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		transient bool
		connLost  bool
	}{
		{"admin shutdown (restart)", pgErr("57P01"), true, true},
		{"starting up", pgErr("57P03"), true, true},
		{"read only (old primary)", pgErr("25006"), true, true},
		{"connection failure class 08", pgErr("08006"), true, true},
		{"too many connections", pgErr("53300"), true, false},
		{"serialization failure", pgErr("40001"), true, false},
		{"statement timeout", pgErr("57014"), false, false},
		{"syntax error", pgErr("42601"), false, false},
		{"unique violation", pgErr("23505"), false, false},
		{"no rows", pgx.ErrNoRows, false, false},
		{"connection reset", fmt.Errorf("read: %w", syscall.ECONNRESET), true, true},
		{"connection refused", fmt.Errorf("dial: %w", syscall.ECONNREFUSED), true, true},
		{"unexpected eof", io.ErrUnexpectedEOF, true, true},
		{"attempt timed out", context.DeadlineExceeded, true, true},
		{"client left", context.Canceled, false, false},
		{"nil", nil, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Transient(tt.err); got != tt.transient {
				t.Errorf("Transient = %v, want %v", got, tt.transient)
			}
			if got := ConnectionLost(tt.err); got != tt.connLost {
				t.Errorf("ConnectionLost = %v, want %v", got, tt.connLost)
			}
		})
	}
}

func TestStatementTimeout(t *testing.T) {
	if !StatementTimeout(pgErr("57014")) || StatementTimeout(pgErr("57P01")) {
		t.Fatal("StatementTimeout misclassifies")
	}
}

func TestBackoffIsCappedAndPositive(t *testing.T) {
	b := Backoff{Base: 100 * time.Millisecond, Max: 2 * time.Second}
	for retry := 1; retry < 100; retry++ {
		if d := b.Delay(retry); d <= 0 || d > b.Max+1 {
			t.Fatalf("Delay(%d) = %v", retry, d)
		}
	}
}

var fast = Backoff{Base: time.Millisecond, Max: time.Millisecond}

func TestRetryRecoversFromFailover(t *testing.T) {
	calls, seen := 0, 0
	attempts, err := Retry(context.Background(), time.Second, fast, func(error) { seen++ }, func(context.Context) error {
		calls++
		if calls < 3 {
			return pgErr("57P01")
		}
		return nil
	})
	if err != nil || attempts != 3 || seen != 2 {
		t.Fatalf("attempts=%d seen=%d err=%v", attempts, seen, err)
	}
}

func TestRetryStopsOnPermanentError(t *testing.T) {
	calls := 0
	attempts, err := Retry(context.Background(), time.Second, fast, nil, func(context.Context) error {
		calls++
		return pgErr("42601")
	})
	if attempts != 1 || calls != 1 || err == nil {
		t.Fatalf("attempts=%d calls=%d err=%v", attempts, calls, err)
	}
}

func TestRetryGivesEachAttemptItsOwnTimeout(t *testing.T) {
	calls := 0
	attempts, err := Retry(context.Background(), 20*time.Millisecond, fast, nil, func(ctx context.Context) error {
		calls++
		if calls == 1 {
			<-ctx.Done() // a silent socket: only the attempt timeout ends it
			return ctx.Err()
		}
		return nil
	})
	if err != nil || attempts != 2 {
		t.Fatalf("attempts=%d err=%v", attempts, err)
	}
}

func TestRetryStopsWhenTheRequestEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := Retry(ctx, time.Second, fast, nil, func(context.Context) error { return pgErr("57P03") })
	if !errors.Is(err, context.DeadlineExceeded) || !Transient(err) {
		t.Fatalf("err = %v; want a transient error that also reports the deadline", err)
	}
}
