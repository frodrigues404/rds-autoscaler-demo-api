// Command loadgen stresses the orders API and prints, every interval, the
// throughput, latency and errors of each kind of request, plus which
// database server answers, so a Multi-AZ failover shows up in the output.
//
//	loadgen -url http://localhost:8080 -reports 12 -writers 4 -readers 8
package main

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type kind int

const (
	kindReport kind = iota
	kindWrite
	kindRead
	kinds
)

var kindNames = [kinds]string{"report", "write", "read"}

// window collects the results of one interval.
type window struct {
	mu        sync.Mutex
	latencies [kinds][]time.Duration
	errors    [kinds]map[string]int // by status code or "net"
	shed      [kinds]int
	retried   [kinds]int // answered after the API retried the database
	replayed  int        // writes answered by the idempotency key
}

func newWindow() *window {
	w := &window{}
	for k := range w.errors {
		w.errors[k] = map[string]int{}
	}
	return w
}

type result struct {
	kind     kind
	took     time.Duration
	status   int
	err      error
	attempts int
	replayed bool
}

func (w *window) add(r result) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case r.err != nil:
		w.errors[r.kind]["net"]++
	case r.status == http.StatusTooManyRequests:
		w.shed[r.kind]++
	case r.status >= 400:
		w.errors[r.kind][strconv.Itoa(r.status)]++
	default:
		w.latencies[r.kind] = append(w.latencies[r.kind], r.took)
		if r.attempts > 1 {
			w.retried[r.kind]++
		}
		if r.replayed {
			w.replayed++
		}
	}
}

type totals struct {
	ok, errs, shed, retried, replayed int
}

func main() {
	url := flag.String("url", "http://localhost:8080", "API base URL")
	reports := flag.Int("reports", 12, "concurrent sales report workers (the CPU load)")
	writers := flag.Int("writers", 4, "concurrent order writers")
	readers := flag.Int("readers", 8, "concurrent order readers")
	duration := flag.Duration("duration", 0, "how long to run (0 = until Ctrl-C)")
	interval := flag.Duration("interval", 5*time.Second, "how often to print a line")
	maxOrder := flag.Int64("max-order", 2_000_000, "highest order id the readers ask for")
	think := flag.Duration("think", 0, "pause of each worker between requests (e.g. 50ms for a realistic pace against a local database)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	client := &http.Client{
		Timeout:   90 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 256, IdleConnTimeout: time.Minute},
	}
	g := &gen{url: strings.TrimRight(*url, "/"), client: client, maxOrder: *maxOrder, think: *think}
	g.cur.Store(newWindow())

	fmt.Printf("loadgen: %s  reports=%d writers=%d readers=%d\n", g.url, *reports, *writers, *readers)
	var wg sync.WaitGroup
	for range *reports {
		wg.Go(func() { g.loop(ctx, g.report) })
	}
	for range *writers {
		wg.Go(func() { g.loop(ctx, g.write) })
	}
	for range *readers {
		wg.Go(func() { g.loop(ctx, g.read) })
	}

	var sum [kinds]totals
	var lastServer serverState
	tick := time.NewTicker(*interval)
	defer tick.Stop()
	printHeader()
	for done := false; !done; {
		select {
		case <-ctx.Done():
			done = true
		case <-tick.C:
		}
		w := g.cur.Swap(newWindow())
		srv := g.server(context.Background())
		printLine(w, *interval, srv, &lastServer, &sum)
	}
	wg.Wait()

	fmt.Println("\nsummary")
	for k := range kinds {
		t := sum[k]
		fmt.Printf("  %-6s ok=%d errors=%d shed=%d retried_by_api=%d", kindNames[k], t.ok, t.errs, t.shed, t.retried)
		if k == kindWrite {
			fmt.Printf(" replayed=%d", t.replayed)
		}
		fmt.Println()
	}
}

type gen struct {
	url      string
	client   *http.Client
	maxOrder int64
	think    time.Duration
	cur      atomic.Pointer[window]
}

func (g *gen) loop(ctx context.Context, fn func(context.Context) result) {
	for ctx.Err() == nil {
		r := fn(ctx)
		if ctx.Err() != nil {
			return
		}
		g.cur.Load().add(r)
		// Back off on overload or failure, like a well behaved client.
		if r.err != nil || r.status == http.StatusTooManyRequests || r.status >= 500 {
			sleep(ctx, time.Second)
		} else if g.think > 0 {
			sleep(ctx, g.think)
		}
	}
}

func (g *gen) do(ctx context.Context, k kind, req *http.Request) result {
	start := time.Now()
	res, err := g.client.Do(req.WithContext(ctx))
	r := result{kind: k, took: time.Since(start), err: err}
	if err != nil {
		return r
	}
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	r.took = time.Since(start)
	r.status = res.StatusCode
	r.attempts, _ = strconv.Atoi(res.Header.Get("X-DB-Attempts"))
	r.replayed = res.Header.Get("Idempotent-Replayed") == "true"
	return r
}

func (g *gen) report(ctx context.Context) result {
	req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/reports/sales?days=%d", g.url, 15+rand.IntN(76)), nil)
	return g.do(ctx, kindReport, req)
}

func (g *gen) read(ctx context.Context) result {
	req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/orders/%d", g.url, 1+rand.Int64N(g.maxOrder)), nil)
	return g.do(ctx, kindRead, req)
}

// write creates an order and, like a real client, retries a 503 or a network
// error with the same Idempotency-Key, so a write whose outcome was unknown
// is never duplicated. Only the final outcome is counted.
func (g *gen) write(ctx context.Context) result {
	var b [16]byte
	crand.Read(b[:])
	key := hex.EncodeToString(b[:])
	body, _ := json.Marshal(map[string]any{
		"customer_id": 1 + rand.IntN(100_000), "product_id": 1 + rand.IntN(1_000), "quantity": 1 + rand.IntN(5),
	})
	start := time.Now()
	var r result
	for attempt := 0; ; attempt++ {
		req, _ := http.NewRequest(http.MethodPost, g.url+"/orders", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		r = g.do(ctx, kindWrite, req)
		retryable := r.err != nil || r.status == http.StatusServiceUnavailable
		if !retryable || attempt == 4 || ctx.Err() != nil {
			if attempt > 0 {
				r.attempts = max(r.attempts, 2) // the client retried too
			}
			break
		}
		sleep(ctx, time.Duration(1+attempt)*time.Second)
	}
	r.took = time.Since(start)
	return r
}

type serverState struct {
	Addr      string    `json:"addr"`
	StartedAt time.Time `json:"started_at"`
	err       string
	retries   int64
	resets    int64
}

func (g *gen) server(ctx context.Context) serverState {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, g.url+"/stats", nil)
	res, err := g.client.Do(req)
	if err != nil {
		return serverState{err: "api unreachable"}
	}
	defer res.Body.Close()
	var out struct {
		Server      *serverState `json:"server"`
		ServerError string       `json:"server_error"`
		DB          struct {
			Retries    int64 `json:"retries"`
			PoolResets int64 `json:"pool_resets"`
		} `json:"db"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return serverState{err: "bad /stats"}
	}
	s := serverState{err: "db unreachable"}
	if out.Server != nil {
		s = *out.Server
	}
	s.retries, s.resets = out.DB.Retries, out.DB.PoolResets
	return s
}

func printHeader() {
	cell := fmt.Sprintf("%6s %5s %5s %4s", "rps", "p50", "p99", "err")
	fmt.Printf("%-8s | %-31s | %-31s | %-31s | %s\n", "", "reports", "writes", "reads", "")
	fmt.Printf("%-8s | %-31s | %-31s | %-31s | %s\n", "time", cell, cell, cell, "database")
}

func printLine(w *window, interval time.Duration, srv serverState, last *serverState, sum *[kinds]totals) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var cols []string
	for k := range kinds {
		lat := w.latencies[k]
		slices.Sort(lat)
		errs := 0
		for _, n := range w.errors[k] {
			errs += n
		}
		sum[k].ok += len(lat)
		sum[k].errs += errs
		sum[k].shed += w.shed[k]
		sum[k].retried += w.retried[k]
		if k == kindWrite {
			sum[k].replayed += w.replayed
		}
		cols = append(cols, fmt.Sprintf("%6.1f %5s %5s %4d%s",
			float64(len(lat))/interval.Seconds(), short(pct(lat, 0.5)), short(pct(lat, 0.99)), errs, flags(w, k)))
	}
	db := srv.err
	if db == "" {
		db = fmt.Sprintf("%s retries=%d resets=%d", srv.Addr, srv.retries, srv.resets)
	}
	fmt.Printf("%-8s | %-31s | %-31s | %-31s | %s\n", time.Now().Format("15:04:05"), cols[0], cols[1], cols[2], db)

	switch {
	case srv.err != "":
	case last.Addr != "" && srv.Addr != last.Addr:
		fmt.Printf(">>> FAILOVER: the database now answers from %s (was %s)\n", srv.Addr, last.Addr)
	case !last.StartedAt.IsZero() && !srv.StartedAt.Equal(last.StartedAt):
		fmt.Printf(">>> DATABASE RESTARTED at %s\n", srv.StartedAt.Local().Format("15:04:05"))
	}
	if srv.err == "" {
		*last = srv
	}
}

// flags marks shed requests (429) and answers that needed a database retry.
func flags(w *window, k kind) string {
	var s string
	if w.shed[k] > 0 {
		s += fmt.Sprintf(" s%d", w.shed[k])
	}
	if w.retried[k] > 0 {
		s += fmt.Sprintf(" r%d", w.retried[k])
	}
	return s
}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[min(len(sorted)-1, int(p*float64(len(sorted))))]
}

func short(d time.Duration) string {
	switch {
	case d == 0:
		return "-"
	case d < time.Second:
		return fmt.Sprintf("%dms", d.Milliseconds())
	default:
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}
