package api

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func testServer() *Server {
	return New(nil, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		RequestTimeout: time.Second, StatementTimeout: time.Second, ReportTimeout: time.Second, ReportConcurrency: 1,
	})
}

// Validation answers before any database call (the server has no pool).
func TestValidation(t *testing.T) {
	tests := []struct {
		method, path, body string
		headers            map[string]string
		want               int
	}{
		{"GET", "/orders/abc", "", nil, 400},
		{"GET", "/orders/0", "", nil, 400},
		{"POST", "/orders", `{"customer_id":1,"product_id":1,"quantity":1}`, nil, 400},
		{"POST", "/orders", `{"customer_id":1}`, map[string]string{"Idempotency-Key": "k"}, 400},
		{"POST", "/orders", `{"customer_id":1,"product_id":1,"quantity":1,"x":1}`, map[string]string{"Idempotency-Key": "k"}, 400},
		{"GET", "/reports/sales?days=0", "", nil, 400},
		{"GET", "/reports/sales?days=91", "", nil, 400},
		{"GET", "/healthz", "", nil, 200},
		{"DELETE", "/orders/1", "", nil, 405},
	}
	h := testServer().Handler()
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path+" "+tt.body, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			for k, v := range tt.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.want {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.want, rec.Body)
			}
			if rec.Header().Get("X-Request-ID") == "" {
				t.Error("missing X-Request-ID")
			}
		})
	}
}

func TestDBErrorMapping(t *testing.T) {
	pg := func(code string) error { return fmt.Errorf("q: %w", &pgconn.PgError{Code: code}) }
	tests := []struct {
		name       string
		err        error
		want       int
		retryAfter bool
	}{
		{"failover", pg("57P01"), 503, true},
		{"read only primary", pg("25006"), 503, true},
		{"statement timeout", pg("57014"), 504, false},
		{"request budget spent", context.DeadlineExceeded, 503, true},
		{"bug", pg("42703"), 500, false},
	}
	s := testServer()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			s.dbError(rec, httptest.NewRequest("GET", "/", nil), tt.err)
			if rec.Code != tt.want || (rec.Header().Get("Retry-After") != "") != tt.retryAfter {
				t.Fatalf("status = %d, Retry-After = %q", rec.Code, rec.Header().Get("Retry-After"))
			}
			if strings.Contains(rec.Body.String(), "42703") {
				t.Error("internal error details leaked to the client")
			}
		})
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rec := httptest.NewRecorder()
	s.dbError(rec, httptest.NewRequest("GET", "/", nil).WithContext(ctx), pg("57P01"))
	if rec.Code != 499 {
		t.Fatalf("client gone: status = %d, want 499", rec.Code)
	}
}

func TestReportsAreShedWhenFull(t *testing.T) {
	s := testServer()
	s.RequestTimeout = 5 * time.Second
	s.reports <- struct{}{} // the only slot is taken
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/reports/sales?days=30", nil))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestReportWaitNeverAnswersEmpty(t *testing.T) {
	s := testServer()
	s.RequestTimeout = 50 * time.Millisecond // shorter than the 2 s shed wait
	s.reports <- struct{}{}
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/reports/sales?days=30", nil))
	if rec.Code < 500 || rec.Body.Len() == 0 {
		t.Fatalf("status = %d, body = %q", rec.Code, rec.Body)
	}
}
