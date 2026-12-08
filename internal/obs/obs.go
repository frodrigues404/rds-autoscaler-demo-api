// Package obs holds the API metrics (Prometheus) and tracing (OpenTelemetry).
// The metrics answer "what did the clients see while the database failed
// over?"; the traces show, for one request, each database attempt, the error
// that made it retry and the attempt that succeeded.
package obs

import (
	"context"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// Registry holds every metric of the API.
var Registry = prometheus.NewRegistry()

var (
	// Requests counts HTTP answers by route and status code.
	Requests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "HTTP requests answered, by route and status code.",
	}, []string{"route", "status"})

	// Duration is the HTTP latency, retries included.
	Duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request latency, database retries included.",
		Buckets: []float64{.01, .025, .05, .1, .15, .2, .3, .5, .75, 1, 2, 3, 5, 8, 13, 20, 30, 45},
	}, []string{"route"})

	// DBAttempts counts database attempts by result: ok, transient (will be
	// retried) or error (returned to the handler).
	DBAttempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "db_attempts_total",
		Help: "Database attempts by result: ok, transient (retried) or error.",
	}, []string{"result"})

	// DBRetries counts retries by the error that caused them (SQLSTATE or
	// connection_lost / attempt_timeout).
	DBRetries = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "db_retries_total",
		Help: "Database retries by the error that caused them.",
	}, []string{"reason"})

	// PoolResets counts the times the pool dropped every connection after
	// losing one (a failover).
	PoolResets = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "db_pool_resets_total",
		Help: "Times the pool dropped every connection after losing one.",
	})

	// DBUp is the result of the background probe: 1 when the database
	// answers through the pool, 0 when it does not.
	DBUp = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "db_up",
		Help: "1 when the background probe reaches the database, 0 otherwise.",
	})

	// DBServer is 1 for the address of the server that answers the probe:
	// the address changes on a Multi-AZ failover.
	DBServer = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "db_server_info",
		Help: "1 for the address of the database server that answers.",
	}, []string{"addr"})

	// DNSAnswer is 1 for what each DNS source answers for the database
	// endpoint (system, public, authoritative): see package dnswatch.
	DNSAnswer = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "db_dns_answer_info",
		Help: "1 for the address each DNS source returns for the database endpoint.",
	}, []string{"source", "answer"})
	DNSTTL = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "db_dns_ttl_seconds",
		Help: "TTL of the last DNS answer for the database endpoint, by source (0 for the system resolver).",
	}, []string{"source"})
	DNSLookupErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "db_dns_lookup_errors_total",
		Help: "Failed DNS lookups of the database endpoint, by source.",
	}, []string{"source"})

	// ReportsInFlight and ReportsShed show the load shedding of the report.
	ReportsInFlight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "reports_in_flight",
		Help: "Sales reports running.",
	})
	ReportsShed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "reports_shed_total",
		Help: "Sales reports refused with 429 because every slot was taken.",
	})
)

func init() {
	Registry.MustRegister(Requests, Duration, DBAttempts, DBRetries, PoolResets, DBUp, DBServer,
		DNSAnswer, DNSTTL, DNSLookupErrors,
		ReportsInFlight, ReportsShed,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
}

// RegisterPool exports the pool connection counts.
func RegisterPool(pool *pgxpool.Pool) {
	Registry.MustRegister(poolCollector{pool})
}

var (
	poolConns   = prometheus.NewDesc("db_pool_connections", "Pool connections by state.", []string{"state"}, nil)
	poolMax     = prometheus.NewDesc("db_pool_max_connections", "Pool size limit.", nil, nil)
	poolWaits   = prometheus.NewDesc("db_pool_empty_acquire_total", "Acquires that had to wait for a connection.", nil, nil)
	poolWaitSec = prometheus.NewDesc("db_pool_acquire_wait_seconds_total", "Time spent waiting for a connection.", nil, nil)
)

type poolCollector struct{ pool *pgxpool.Pool }

func (c poolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- poolConns
	ch <- poolMax
	ch <- poolWaits
	ch <- poolWaitSec
}

func (c poolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.pool.Stat()
	ch <- prometheus.MustNewConstMetric(poolConns, prometheus.GaugeValue, float64(s.AcquiredConns()), "acquired")
	ch <- prometheus.MustNewConstMetric(poolConns, prometheus.GaugeValue, float64(s.IdleConns()), "idle")
	ch <- prometheus.MustNewConstMetric(poolConns, prometheus.GaugeValue, float64(s.ConstructingConns()), "connecting")
	ch <- prometheus.MustNewConstMetric(poolMax, prometheus.GaugeValue, float64(s.MaxConns()))
	ch <- prometheus.MustNewConstMetric(poolWaits, prometheus.CounterValue, float64(s.EmptyAcquireCount()))
	ch <- prometheus.MustNewConstMetric(poolWaitSec, prometheus.CounterValue, s.EmptyAcquireWaitTime().Seconds())
}

// SetupTracing sends traces to the OTLP endpoint in
// OTEL_EXPORTER_OTLP_ENDPOINT (e.g. http://jaeger:4318). Without it, tracing
// is off and the returned shutdown does nothing.
func SetupTracing(ctx context.Context, service string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return func(context.Context) error { return nil }, nil
	}
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(service)),
		resource.WithFromEnv(), resource.WithTelemetrySDK(), resource.WithHost())
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		// A large queue: under heavy load the default (2048 spans) drops
		// spans. OTEL_TRACES_SAMPLER / _ARG set the sampling (default: all).
		sdktrace.WithBatcher(exp, sdktrace.WithBatchTimeout(2*time.Second),
			sdktrace.WithMaxQueueSize(50_000), sdktrace.WithMaxExportBatchSize(2_048)),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}
