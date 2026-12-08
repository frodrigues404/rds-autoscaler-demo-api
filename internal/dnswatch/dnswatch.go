// Package dnswatch resolves the database endpoint every few seconds through
// three paths and records what each one answers:
//
//   - system: the resolver the API itself uses to connect (the container's
//     resolv.conf, then the host, the router and the ISP);
//   - public: a public recursive resolver (1.1.1.1 by default), over TCP;
//   - authoritative: the name servers of the endpoint's zone, found from the
//     root and asked directly over TCP with recursion off, so no cache sits
//     in between.
//
// On a Multi-AZ failover RDS points the endpoint to the new primary. If the
// authoritative answer changes long before the system one, the delay is in
// the caches on the way, not in RDS.
package dnswatch

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"regexp"
	"slices"
	"strings"
	"time"

	"golang.org/x/net/dns/dnsmessage"

	"orders-api/internal/obs"
)

// Sources, in the order they are logged and drawn.
const (
	System        = "system"
	Public        = "public"
	Authoritative = "authoritative"
)

// Config sets what is resolved and through which servers.
type Config struct {
	Host     string        // the database endpoint
	Interval time.Duration // time between two rounds
	Public   string        // public resolver, host:port; empty to skip it
	Timeout  time.Duration // per query
}

// Answer is what one source returned in one round.
type Answer struct {
	Source string
	IPs    []string // sorted A records; for a CNAME without A, the IP its name encodes, if any
	CNAME  string   // CNAME target, when the answer had one
	TTL    uint32   // TTL of the first record (0 for the system resolver, which hides it)
	Err    error
}

// Key is the value compared between rounds and shown in Grafana.
func (a Answer) Key() string {
	if len(a.IPs) > 0 {
		return strings.Join(a.IPs, ",")
	}
	if a.CNAME != "" {
		return a.CNAME
	}
	return "(empty)"
}

// Watcher runs the rounds.
type Watcher struct {
	cfg  Config
	log  *slog.Logger
	auth []string // authoritative servers of the zone, ip:53; found by iterate
	// lookups are replaceable in tests.
	systemLookup func(ctx context.Context, host string) ([]string, error)
	exchange     func(ctx context.Context, server, host string, recursion bool) (dnsmessage.Message, error)
	roots        []string
}

// New returns a watcher for cfg.Host.
func New(cfg Config, log *slog.Logger) *Watcher {
	if cfg.Timeout == 0 {
		cfg.Timeout = time.Second
	}
	cfg.Host = strings.TrimSuffix(cfg.Host, ".")
	return &Watcher{
		cfg:          cfg,
		log:          log,
		systemLookup: net.DefaultResolver.LookupHost,
		exchange:     exchange,
		roots:        rootServers,
	}
}

// Run resolves the endpoint every interval until ctx ends. A name without a
// dot (a container name in local mode) is only resolved through the system:
// it does not exist in public DNS.
func (w *Watcher) Run(ctx context.Context) {
	public := strings.Contains(w.cfg.Host, ".") && w.cfg.Public != ""
	authoritative := strings.Contains(w.cfg.Host, ".")
	last := map[string]Answer{}
	t := time.NewTicker(w.cfg.Interval)
	defer t.Stop()
	for {
		var round []Answer
		round = append(round, w.system(ctx))
		if public {
			round = append(round, w.query(ctx, Public, []string{w.cfg.Public}, true))
		}
		if authoritative {
			round = append(round, w.authoritative(ctx))
		}
		if ctx.Err() != nil {
			return
		}
		for _, a := range round {
			w.record(a, last)
		}
		select {
		case <-t.C:
		case <-ctx.Done():
			return
		}
	}
}

// record updates the metrics and logs only changes: a new answer, a source
// starting to fail, or recovering.
func (w *Watcher) record(a Answer, last map[string]Answer) {
	prev, seen := last[a.Source]
	if a.Err != nil {
		obs.DNSLookupErrors.WithLabelValues(a.Source).Inc()
		if !seen || prev.Err == nil {
			w.log.Warn("endpoint DNS lookup failing", "source", a.Source, "host", w.cfg.Host, "error", a.Err.Error())
		}
		// Keep the last good answer: an error is not a change of address.
		if seen && prev.Err == nil {
			a.IPs, a.CNAME = prev.IPs, prev.CNAME
		}
		last[a.Source] = a
		return
	}
	obs.DNSTTL.WithLabelValues(a.Source).Set(float64(a.TTL))
	key := a.Key()
	switch {
	case !seen || (prev.Err != nil && prev.Key() == "(empty)"):
		w.log.Info("endpoint DNS answer", "source", a.Source, "host", w.cfg.Host, "answer", key, "cname", a.CNAME, "ttl", a.TTL)
	case prev.Key() != key:
		obs.DNSAnswer.DeleteLabelValues(a.Source, prev.Key())
		w.log.Warn("endpoint DNS answer changed", "source", a.Source, "host", w.cfg.Host,
			"from", prev.Key(), "to", key, "cname", a.CNAME, "ttl", a.TTL)
	case prev.Err != nil:
		w.log.Info("endpoint DNS lookup recovered", "source", a.Source, "answer", key)
	}
	obs.DNSAnswer.WithLabelValues(a.Source, key).Set(1)
	last[a.Source] = a
}

func (w *Watcher) system(ctx context.Context) Answer {
	ctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
	defer cancel()
	ips, err := w.systemLookup(ctx, w.cfg.Host)
	if err != nil {
		return Answer{Source: System, Err: err}
	}
	// IPv4 only, to compare with the A records of the other sources.
	var v4 []string
	for _, ip := range ips {
		if p := net.ParseIP(ip); p != nil && p.To4() != nil {
			v4 = append(v4, ip)
		}
	}
	if len(v4) == 0 {
		return Answer{Source: System, Err: fmt.Errorf("no IPv4 address in %v", ips)}
	}
	slices.Sort(v4)
	return Answer{Source: System, IPs: v4}
}

// authoritative asks the servers that hold the endpoint's zone. They are
// found once by walking down from the root and kept; if they stop answering
// for the name (a referral, a refusal), they are found again.
func (w *Watcher) authoritative(ctx context.Context) Answer {
	if len(w.auth) > 0 {
		a := w.query(ctx, Authoritative, w.auth, false)
		if a.Err == nil || !errors.Is(a.Err, errNotAuthoritative) {
			return a
		}
		w.auth = nil
	}
	servers, a, err := w.iterate(ctx)
	if err != nil {
		return Answer{Source: Authoritative, Err: err}
	}
	w.auth = servers
	w.log.Info("endpoint DNS authoritative servers", "host", w.cfg.Host, "servers", servers)
	a.Source = Authoritative
	return a
}

// Root servers a to d (IPv4): the start of the walk.
var rootServers = []string{"198.41.0.4:53", "170.247.170.2:53", "192.33.4.12:53", "199.7.91.13:53"}

// iterate resolves the name the way a recursive resolver does, without any
// cache: ask a root server, follow the referrals to the servers of each
// zone, and stop at the first authoritative answer. That answer is not
// followed through a CNAME: the endpoint's own record is what RDS changes.
func (w *Watcher) iterate(ctx context.Context) ([]string, Answer, error) {
	servers := w.roots
	for range 12 {
		var (
			m       dnsmessage.Message
			lastErr error
			ok      bool
		)
		for _, s := range servers {
			qctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
			m, lastErr = w.exchange(qctx, s, w.cfg.Host, false)
			cancel()
			if lastErr == nil && m.Header.RCode == dnsmessage.RCodeSuccess {
				ok = true
				break
			}
			if lastErr == nil {
				lastErr = fmt.Errorf("%s: rcode %s", s, m.Header.RCode)
			}
		}
		if !ok {
			return nil, Answer{}, fmt.Errorf("walking down from the root: %w", lastErr)
		}
		if m.Header.Authoritative && len(m.Answers) > 0 {
			a, err := parse(m)
			return servers, a, err
		}
		next := w.referral(ctx, m)
		if len(next) == 0 {
			return nil, Answer{}, errors.New("walking down from the root: no answer and no referral")
		}
		servers = next
	}
	return nil, Answer{}, errors.New("walking down from the root: too many referrals")
}

// referral returns the IPv4 addresses of the name servers a referral points
// to: from the glue records when present, else by resolving their names.
func (w *Watcher) referral(ctx context.Context, m dnsmessage.Message) []string {
	var names []string
	for _, r := range m.Authorities {
		if ns, ok := r.Body.(*dnsmessage.NSResource); ok {
			names = append(names, strings.ToLower(ns.NS.String()))
		}
	}
	var out []string
	for _, r := range m.Additionals {
		if a, ok := r.Body.(*dnsmessage.AResource); ok && slices.Contains(names, strings.ToLower(r.Header.Name.String())) {
			out = append(out, net.JoinHostPort(net.IP(a.A[:]).String(), "53"))
		}
	}
	if len(out) == 0 {
		for _, n := range names {
			lctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
			ips, err := w.systemLookup(lctx, strings.TrimSuffix(n, "."))
			cancel()
			if err != nil {
				continue
			}
			for _, ip := range ips {
				if p := net.ParseIP(ip); p != nil && p.To4() != nil {
					out = append(out, net.JoinHostPort(ip, "53"))
					break
				}
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

var errNotAuthoritative = errors.New("not authoritative for the name")

// query asks the servers in turn, starting from a random one, until one answers.
func (w *Watcher) query(ctx context.Context, source string, servers []string, recursion bool) Answer {
	var errs []error
	start := rand.IntN(len(servers))
	for i := range servers {
		s := servers[(start+i)%len(servers)]
		qctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
		m, err := w.exchange(qctx, s, w.cfg.Host, recursion)
		cancel()
		if err == nil && !recursion && (!m.Header.Authoritative || m.Header.RCode == dnsmessage.RCodeRefused) {
			err = errNotAuthoritative
		}
		if err == nil {
			var a Answer
			if a, err = parse(m); err == nil {
				a.Source = source
				return a
			}
		}
		errs = append(errs, fmt.Errorf("%s: %w", s, err))
		if ctx.Err() != nil {
			break
		}
	}
	return Answer{Source: source, Err: errors.Join(errs...)}
}

// exchange sends one A query over TCP and returns the reply. TCP, not UDP:
// some home routers and ISPs intercept every UDP query to port 53 and answer
// it themselves, whatever the address it was sent to; TCP reaches the server
// that was asked.
func exchange(ctx context.Context, server, host string, recursion bool) (dnsmessage.Message, error) {
	name, err := dnsmessage.NewName(host + ".")
	if err != nil {
		return dnsmessage.Message{}, err
	}
	id := uint16(rand.Uint32())
	q := dnsmessage.Message{
		Header:    dnsmessage.Header{ID: id, RecursionDesired: recursion},
		Questions: []dnsmessage.Question{{Name: name, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}},
	}
	packet, err := q.AppendPack([]byte{0, 0}) // room for the length prefix
	if err != nil {
		return dnsmessage.Message{}, err
	}
	binary.BigEndian.PutUint16(packet, uint16(len(packet)-2))
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", server)
	if err != nil {
		return dnsmessage.Message{}, err
	}
	defer conn.Close()
	if dl, ok := ctx.Deadline(); ok {
		conn.SetDeadline(dl)
	}
	if _, err := conn.Write(packet); err != nil {
		return dnsmessage.Message{}, err
	}
	var size [2]byte
	if _, err := io.ReadFull(conn, size[:]); err != nil {
		return dnsmessage.Message{}, err
	}
	reply := make([]byte, binary.BigEndian.Uint16(size[:]))
	if _, err := io.ReadFull(conn, reply); err != nil {
		return dnsmessage.Message{}, err
	}
	var m dnsmessage.Message
	if err := m.Unpack(reply); err != nil {
		return dnsmessage.Message{}, err
	}
	if m.Header.ID != id {
		return dnsmessage.Message{}, errors.New("reply for another query")
	}
	return m, nil
}

var ec2Name = regexp.MustCompile(`^ec2-(\d+)-(\d+)-(\d+)-(\d+)\.`)

// parse turns an answer into IPs and CNAME. An authoritative server of the
// RDS zone answers only the CNAME (ec2-a-b-c-d.compute-1.amazonaws.com for a
// public endpoint): the IP is then read from that name.
func parse(m dnsmessage.Message) (Answer, error) {
	if m.Header.RCode != dnsmessage.RCodeSuccess {
		return Answer{}, fmt.Errorf("rcode %s", m.Header.RCode)
	}
	var a Answer
	for i, r := range m.Answers {
		if i == 0 {
			a.TTL = r.Header.TTL
		}
		switch b := r.Body.(type) {
		case *dnsmessage.AResource:
			a.IPs = append(a.IPs, net.IP(b.A[:]).String())
		case *dnsmessage.CNAMEResource:
			if a.CNAME == "" {
				a.CNAME = strings.TrimSuffix(b.CNAME.String(), ".")
			}
		}
	}
	if len(a.IPs) == 0 && a.CNAME != "" {
		if g := ec2Name.FindStringSubmatch(a.CNAME); g != nil {
			a.IPs = []string{strings.Join(g[1:], ".")}
		}
	}
	if len(a.IPs) == 0 && a.CNAME == "" {
		return Answer{}, errors.New("empty answer")
	}
	slices.Sort(a.IPs)
	return a, nil
}
