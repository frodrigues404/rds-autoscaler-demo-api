// Package api is the orders HTTP API. Every database call goes through
// db.Do, so transient failures (a Multi-AZ failover during a class change)
// are retried on a fresh connection, and every failure maps to a clear status
// code instead of a hung request or a 500.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"orders-api/internal/db"
	"orders-api/internal/obs"
)

// Config holds the API settings.
type Config struct {
	// RequestTimeout is the total time budget of a request, retries
	// included. It should cover a typical failover (30 to 60 seconds).
	RequestTimeout time.Duration
	// StatementTimeout is the server side limit of the short queries;
	// ReportTimeout the one of the sales report.
	StatementTimeout time.Duration
	ReportTimeout    time.Duration
	// ReportConcurrency caps the reports running at once, so a report
	// storm cannot take every pooled connection from reads and writes.
	ReportConcurrency int
}

// Server serves the API.
type Server struct {
	DB  *db.DB
	Log *slog.Logger
	Config

	reports  chan struct{}
	started  time.Time
	draining atomic.Bool
	status   [6]atomic.Int64 // requests by status class: 1xx..5xx
	shed     atomic.Int64
}

// New returns a server.
func New(d *db.DB, log *slog.Logger, cfg Config) *Server {
	return &Server{DB: d, Log: log, Config: cfg, reports: make(chan struct{}, max(1, cfg.ReportConcurrency)), started: time.Now()}
}

// Drain makes /readyz fail, so a load balancer stops sending traffic before
// shutdown.
func (s *Server) Drain() { s.draining.Store(true) }

// Handler returns the routes with the middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("GET /stats", s.stats)
	mux.Handle("GET /metrics", promhttp.HandlerFor(obs.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /orders/{id}", s.getOrder)
	mux.HandleFunc("POST /orders", s.createOrder)
	mux.HandleFunc("GET /reports/sales", s.salesReport)
	return s.middleware(mux)
}

// --- probes and stats ---

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		writeError(w, r, http.StatusServiceUnavailable, "shutting down")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.DB.Pool.Ping(ctx); err != nil {
		w.Header().Set("Retry-After", "2")
		writeError(w, r, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

type serverInfo struct {
	Addr      string    `json:"addr"`
	StartedAt time.Time `json:"started_at"`
	Version   string    `json:"version"`
}

// stats shows the API counters and which database server answers. The
// server address changes on a Multi-AZ failover, and started_at on a
// restart: the load generator prints both.
func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{
		"uptime_seconds": int(time.Since(s.started).Seconds()),
		"requests": map[string]int64{
			"2xx": s.status[2].Load(), "4xx": s.status[4].Load(), "5xx": s.status[5].Load(), "shed": s.shed.Load(),
		},
		"db": s.DB.Stats(),
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	var info serverInfo
	_, err := s.DB.Do(ctx, 2*time.Second, func(ctx context.Context) error {
		return s.DB.Pool.QueryRow(ctx,
			`SELECT coalesce(host(inet_server_addr()), 'local'), pg_postmaster_start_time(), current_setting('server_version')`).
			Scan(&info.Addr, &info.StartedAt, &info.Version)
	})
	if err != nil {
		out["server_error"] = err.Error()
	} else {
		out["server"] = info
	}
	writeJSON(w, http.StatusOK, out)
}

// --- orders ---

type order struct {
	ID          int64     `json:"id"`
	CustomerID  int64     `json:"customer_id"`
	ProductID   int64     `json:"product_id"`
	Product     string    `json:"product,omitempty"`
	Quantity    int       `json:"quantity"`
	AmountCents int64     `json:"amount_cents"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, r, http.StatusBadRequest, "id must be a positive integer")
		return
	}
	var o order
	attempts, err := s.DB.Do(r.Context(), s.attemptTimeout(s.StatementTimeout), func(ctx context.Context) error {
		return s.DB.Pool.QueryRow(ctx, `
			SELECT o.id, o.customer_id, o.product_id, p.name, o.quantity, o.amount_cents, o.status, o.created_at
			FROM orders o JOIN products p ON p.id = o.product_id
			WHERE o.id = $1`, id).
			Scan(&o.ID, &o.CustomerID, &o.ProductID, &o.Product, &o.Quantity, &o.AmountCents, &o.Status, &o.CreatedAt)
	})
	setAttempts(w, attempts)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeError(w, r, http.StatusNotFound, "order not found")
	case err != nil:
		s.dbError(w, r, err)
	default:
		writeJSON(w, http.StatusOK, o)
	}
}

type newOrder struct {
	CustomerID int64 `json:"customer_id"`
	ProductID  int64 `json:"product_id"`
	Quantity   int   `json:"quantity"`
}

// createOrder needs an Idempotency-Key header. If the connection dies while
// the insert commits, neither the API nor the client knows whether the order
// exists; with the key, a retry (by the API or by the client) returns the
// order created the first time instead of a duplicate.
func (s *Server) createOrder(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 128 {
		writeError(w, r, http.StatusBadRequest, "Idempotency-Key header is required (up to 128 characters)")
		return
	}
	var in newOrder
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if in.CustomerID <= 0 || in.ProductID <= 0 || in.Quantity < 1 || in.Quantity > 100 {
		writeError(w, r, http.StatusBadRequest, "customer_id and product_id must be positive and quantity in [1, 100]")
		return
	}

	var o order
	var created, productFound bool
	attempts, err := s.DB.Do(r.Context(), s.attemptTimeout(s.StatementTimeout), func(ctx context.Context) error {
		err := s.DB.Pool.QueryRow(ctx, `
			INSERT INTO orders (customer_id, product_id, quantity, amount_cents, status, idempotency_key)
			SELECT $1::bigint, p.id, $3::int, $3::int * p.price_cents, 'paid', $4::text FROM products p WHERE p.id = $2::bigint
			ON CONFLICT (idempotency_key) DO NOTHING
			RETURNING id, customer_id, product_id, quantity, amount_cents, status, created_at`,
			in.CustomerID, in.ProductID, in.Quantity, key).
			Scan(&o.ID, &o.CustomerID, &o.ProductID, &o.Quantity, &o.AmountCents, &o.Status, &o.CreatedAt)
		if err == nil {
			created, productFound = true, true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// Nothing inserted: the key was used before, or the product does
		// not exist.
		err = s.DB.Pool.QueryRow(ctx, `
			SELECT id, customer_id, product_id, quantity, amount_cents, status, created_at
			FROM orders WHERE idempotency_key = $1`, key).
			Scan(&o.ID, &o.CustomerID, &o.ProductID, &o.Quantity, &o.AmountCents, &o.Status, &o.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			created, productFound = false, false
			return nil
		}
		created, productFound = false, err == nil
		return err
	})
	setAttempts(w, attempts)
	switch {
	case err != nil:
		s.dbError(w, r, err)
	case !productFound:
		writeError(w, r, http.StatusUnprocessableEntity, "product not found")
	case created:
		writeJSON(w, http.StatusCreated, o)
	default:
		w.Header().Set("Idempotent-Replayed", "true")
		writeJSON(w, http.StatusOK, o)
	}
}

// --- report ---

type salesRow struct {
	Region      string  `json:"region"`
	Category    string  `json:"category"`
	Orders      int64   `json:"orders"`
	RevenueCent int64   `json:"revenue_cents"`
	P95Cents    float64 `json:"p95_order_cents"`
	Customers   int64   `json:"distinct_customers"`
}

// salesReport is the expensive query: joins and aggregates the orders of
// the last N days. It is what the load generator uses to push the database
// CPU up.
func (s *Server) salesReport(w http.ResponseWriter, r *http.Request) {
	days, err := strconv.Atoi(r.URL.Query().Get("days"))
	if err != nil || days < 1 || days > 90 {
		writeError(w, r, http.StatusBadRequest, "days must be an integer in [1, 90]")
		return
	}

	// Load shedding: wait briefly for a slot, then answer 429 so the
	// client backs off instead of queueing forever.
	select {
	case s.reports <- struct{}{}:
		obs.ReportsInFlight.Inc()
		defer func() { <-s.reports; obs.ReportsInFlight.Dec() }()
	case <-time.After(2 * time.Second):
		s.shed.Add(1)
		obs.ReportsShed.Inc()
		w.Header().Set("Retry-After", "1")
		writeError(w, r, http.StatusTooManyRequests, "too many reports running, retry later")
		return
	case <-r.Context().Done():
		// Never an empty 200: the client left, or the request budget ran out
		// while waiting for a slot.
		s.dbError(w, r, r.Context().Err())
		return
	}

	var rows []salesRow
	attempts, err := s.DB.Do(r.Context(), s.attemptTimeout(s.ReportTimeout), func(ctx context.Context) error {
		rows = rows[:0]
		tx, err := s.DB.Pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		if err != nil {
			return err
		}
		defer tx.Rollback(context.WithoutCancel(ctx))
		if _, err := tx.Exec(ctx, "SELECT set_config('statement_timeout', $1, true)",
			strconv.FormatInt(s.ReportTimeout.Milliseconds(), 10)); err != nil {
			return err
		}
		res, err := tx.Query(ctx, `
			SELECT c.region, p.category, count(*), sum(o.amount_cents)::bigint,
			       percentile_cont(0.95) WITHIN GROUP (ORDER BY o.amount_cents),
			       count(DISTINCT o.customer_id)
			FROM orders o
			JOIN customers c ON c.id = o.customer_id
			JOIN products p ON p.id = o.product_id
			WHERE o.created_at >= now() - make_interval(days => $1) AND o.status <> 'cancelled'
			GROUP BY c.region, p.category
			ORDER BY 4 DESC`, days)
		if err != nil {
			return err
		}
		rows, err = pgx.CollectRows(res, func(row pgx.CollectableRow) (salesRow, error) {
			var s salesRow
			err := row.Scan(&s.Region, &s.Category, &s.Orders, &s.RevenueCent, &s.P95Cents, &s.Customers)
			return s, err
		})
		if err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
	setAttempts(w, attempts)
	if err != nil {
		s.dbError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"days": days, "rows": rows})
}

// --- errors and middleware ---

// attemptTimeout leaves room for the server to cancel a slow query first
// (a statement timeout, not retried) before the attempt gives up on the
// connection (retried).
func (s *Server) attemptTimeout(statement time.Duration) time.Duration {
	return statement + 3*time.Second
}

// dbError maps a database error to a status code. Clients can retry 503 and
// 429 safely (writes carry an idempotency key); 504 means the query itself is
// too slow and retrying will not help.
func (s *Server) dbError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(r.Context().Err(), context.Canceled):
		// The client left; nobody reads the answer.
		w.WriteHeader(499)
	case db.StatementTimeout(err):
		writeError(w, r, http.StatusGatewayTimeout, "query took too long")
	case db.Transient(err):
		w.Header().Set("Retry-After", "2")
		writeError(w, r, http.StatusServiceUnavailable, "database temporarily unavailable, retry later")
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, r, http.StatusGatewayTimeout, "request timed out")
	default:
		writeError(w, r, http.StatusInternalServerError, "internal error")
	}
	s.Log.Warn("database error", "request_id", requestID(r.Context()), "path", r.URL.Path, "error", err.Error())
}

func setAttempts(w http.ResponseWriter, n int) {
	w.Header().Set("X-DB-Attempts", strconv.Itoa(n))
}

type ctxKey struct{}

func requestID(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

// probes are not counted in the metrics nor logged.
func probe(path string) bool {
	return path == "/healthz" || path == "/readyz" || path == "/metrics"
}

func (s *Server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := r.Header.Get("X-Request-ID")
		if id == "" || len(id) > 64 {
			var b [8]byte
			rand.Read(b[:])
			id = hex.EncodeToString(b[:])
		}
		w.Header().Set("X-Request-ID", id)
		span := trace.SpanFromContext(r.Context())
		if sc := span.SpanContext(); sc.HasTraceID() {
			w.Header().Set("X-Trace-ID", sc.TraceID().String())
		}
		ctx, cancel := context.WithTimeout(context.WithValue(r.Context(), ctxKey{}, id), s.RequestTimeout)
		defer cancel()
		rec := &recorder{ResponseWriter: w}
		req := r.WithContext(ctx)
		defer func() {
			if p := recover(); p != nil {
				s.Log.Error("panic", "request_id", id, "panic", p)
				if rec.status == 0 {
					writeError(rec, r, http.StatusInternalServerError, "internal error")
				}
			}
			if c := rec.status / 100; c >= 1 && c <= 5 {
				s.status[c].Add(1)
			}
			if probe(r.URL.Path) {
				return
			}
			// The mux sets the matched pattern on the request it served:
			// "GET /orders/{id}", not one label per id.
			route := req.Pattern
			if route == "" {
				route = "unmatched"
			}
			took := time.Since(start)
			obs.Requests.WithLabelValues(route, strconv.Itoa(rec.status)).Inc()
			obs.Duration.WithLabelValues(route).Observe(took.Seconds())
			span.SetName(route)
			span.SetAttributes(attribute.String("http.route", route), attribute.String("request.id", id))
			attempts := rec.Header().Get("X-DB-Attempts")
			level := slog.LevelDebug
			if attempts != "" && attempts != "1" {
				// Requests saved by a retry: the evidence of the failover.
				level = slog.LevelInfo
			}
			s.Log.Log(ctx, level, "request", "request_id", id, "trace_id", rec.Header().Get("X-Trace-ID"),
				"method", r.Method, "route", route, "status", rec.status,
				"duration_ms", took.Milliseconds(), "db_attempts", attempts)
		}()
		next.ServeHTTP(rec, req)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, r *http.Request, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg, "request_id": requestID(r.Context())})
}
