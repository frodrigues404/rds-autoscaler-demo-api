// Command api serves the orders API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"orders-api/internal/api"
	"orders-api/internal/db"
	"orders-api/internal/dnswatch"
	"orders-api/internal/obs"
)

func main() {
	healthcheck := flag.Bool("healthcheck", false, "check /healthz of the local server and exit (for the container healthcheck)")
	flag.Parse()
	port := env("PORT", "8080")
	if *healthcheck {
		os.Exit(check(port))
	}

	level := slog.LevelInfo
	if os.Getenv("LOG_LEVEL") == "debug" {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	if err := run(log, port); err != nil {
		log.Error("fatal", "error", err.Error())
		os.Exit(1)
	}
}

func run(log *slog.Logger, port string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := obs.SetupTracing(ctx, "orders-api")
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownTracing(sctx)
	}()

	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is required (make infra writes it to .env)")
	}
	cfg := api.Config{
		RequestTimeout:    duration("REQUEST_TIMEOUT", 45*time.Second),
		StatementTimeout:  duration("DB_STATEMENT_TIMEOUT", 5*time.Second),
		ReportTimeout:     duration("REPORT_TIMEOUT", 20*time.Second),
		ReportConcurrency: integer("REPORT_CONCURRENCY", 16),
	}
	d, err := db.Open(ctx, db.Config{
		URL:              url,
		MaxConns:         int32(integer("DB_MAX_CONNS", 30)),
		StatementTimeout: cfg.StatementTimeout,
		ConnectTimeout:   duration("DB_CONNECT_TIMEOUT", 3*time.Second),
	}, log)
	if err != nil {
		return err
	}
	defer d.Close()

	log.Info("migrating")
	mctx, cancel := context.WithTimeout(ctx, duration("MIGRATE_TIMEOUT", 15*time.Minute))
	err = d.Migrate(mctx, db.Seed{
		Customers: integer("SEED_CUSTOMERS", 100_000),
		Products:  integer("SEED_PRODUCTS", 1_000),
		Orders:    integer("SEED_ORDERS", 2_000_000),
	})
	cancel()
	if err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	go d.Probe(ctx, duration("DB_PROBE_INTERVAL", 2*time.Second))
	if os.Getenv("DNS_PROBE") != "off" {
		if host, err := endpointHost(url); err != nil {
			log.Warn("DNS probe disabled", "error", err.Error())
		} else {
			go dnswatch.New(dnswatch.Config{
				Host:     host,
				Interval: duration("DNS_PROBE_INTERVAL", 2*time.Second),
				Public:   env("DNS_PROBE_PUBLIC", "1.1.1.1:53"),
			}, log).Run(ctx)
		}
	}

	s := api.New(d, log, cfg)
	// Server spans for every request but the probes; the middleware names
	// them after the route.
	handler := otelhttp.NewHandler(s.Handler(), "http",
		otelhttp.WithFilter(func(r *http.Request) bool {
			return r.URL.Path != "/healthz" && r.URL.Path != "/readyz" && r.URL.Path != "/metrics"
		}))
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("listening", "port", port)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	// Fail readiness first, then let the requests in flight finish.
	log.Info("shutting down")
	s.Drain()
	sctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	return srv.Shutdown(sctx)
}

func check(port string) int {
	c := http.Client{Timeout: 2 * time.Second}
	res, err := c.Get("http://127.0.0.1:" + port + "/healthz")
	if err != nil || res.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func duration(key string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(key)); err == nil && d > 0 {
		return d
	}
	return def
}

func integer(key string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(key)); err == nil && n > 0 {
		return n
	}
	return def
}

// endpointHost returns the host of a postgres:// URL (the database endpoint).
func endpointHost(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	if u.Hostname() == "" {
		return "", errors.New("DATABASE_URL has no host")
	}
	return u.Hostname(), nil
}
