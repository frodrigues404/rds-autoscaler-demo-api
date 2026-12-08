package dnswatch

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

const endpoint = "orders-demo.abc123.us-east-1.rds.amazonaws.com"

// fakeServer answers every A query over TCP with a CNAME (and optional A
// records), like the authoritative servers of the RDS zone do for a public
// endpoint.
func fakeServer(t *testing.T, cname string, a []string, ttl uint32) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			var size [2]byte
			if _, err := io.ReadFull(conn, size[:]); err != nil {
				conn.Close()
				continue
			}
			buf := make([]byte, binary.BigEndian.Uint16(size[:]))
			io.ReadFull(conn, buf)
			var q dnsmessage.Message
			if q.Unpack(buf) != nil {
				conn.Close()
				continue
			}
			r := msg{aa: !q.Header.RecursionDesired, cname: cname, a: a, ttl: ttl}.build()
			r.Header.ID = q.Header.ID
			r.Questions = q.Questions
			out, _ := r.AppendPack([]byte{0, 0})
			binary.BigEndian.PutUint16(out, uint16(len(out)-2))
			conn.Write(out)
			conn.Close()
		}
	}()
	return ln.Addr().String()
}

func TestExchangeAuthoritativeCNAMEOnly(t *testing.T) {
	srv := fakeServer(t, "ec2-44-194-10-91.compute-1.amazonaws.com", nil, 5)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	m, err := exchange(ctx, srv, endpoint, false)
	if err != nil {
		t.Fatal(err)
	}
	if !m.Header.Authoritative {
		t.Fatal("a query without recursion must get the AA bit from the fake")
	}
	a, err := parse(m)
	if err != nil {
		t.Fatal(err)
	}
	if a.CNAME != "ec2-44-194-10-91.compute-1.amazonaws.com" || a.Key() != "44.194.10.91" || a.TTL != 5 {
		t.Fatalf("got %+v, key %q", a, a.Key())
	}
}

func TestExchangeRecursiveChain(t *testing.T) {
	srv := fakeServer(t, "ec2-44-194-10-91.compute-1.amazonaws.com", []string{"44.194.10.91"}, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	m, err := exchange(ctx, srv, endpoint, true)
	if err != nil {
		t.Fatal(err)
	}
	a, err := parse(m)
	if err != nil {
		t.Fatal(err)
	}
	if a.Key() != "44.194.10.91" || a.TTL != 4 {
		t.Fatalf("got %+v", a)
	}
}

func TestParseCNAMEWithoutIP(t *testing.T) {
	m := dnsmessage.Message{Answers: []dnsmessage.Resource{{
		Header: dnsmessage.ResourceHeader{Type: dnsmessage.TypeCNAME, TTL: 5},
		Body:   &dnsmessage.CNAMEResource{CNAME: dnsmessage.MustNewName("ip-10-0-1-5.ec2.internal.")},
	}}}
	a, err := parse(m)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.IPs) != 0 || a.Key() != "ip-10-0-1-5.ec2.internal" {
		t.Fatalf("got %+v", a)
	}
}

func TestParseErrors(t *testing.T) {
	if _, err := parse(dnsmessage.Message{Header: dnsmessage.Header{RCode: dnsmessage.RCodeNameError}}); err == nil {
		t.Fatal("NXDOMAIN must be an error")
	}
	if _, err := parse(dnsmessage.Message{}); err == nil {
		t.Fatal("an empty answer must be an error")
	}
}

// msg builds a reply for the stubbed exchange.
type msg struct {
	aa    bool
	rcode dnsmessage.RCode
	cname string
	a     []string
	ns    []string // referral: name servers
	glue  map[string]string
	ttl   uint32
}

func (r msg) build() dnsmessage.Message {
	m := dnsmessage.Message{Header: dnsmessage.Header{Response: true, Authoritative: r.aa, RCode: r.rcode}}
	name := dnsmessage.MustNewName(endpoint + ".")
	if r.cname != "" {
		m.Answers = append(m.Answers, dnsmessage.Resource{
			Header: dnsmessage.ResourceHeader{Name: name, Type: dnsmessage.TypeCNAME, Class: dnsmessage.ClassINET, TTL: r.ttl},
			Body:   &dnsmessage.CNAMEResource{CNAME: dnsmessage.MustNewName(r.cname + ".")},
		})
	}
	for _, ip := range r.a {
		var b [4]byte
		copy(b[:], net.ParseIP(ip).To4())
		m.Answers = append(m.Answers, dnsmessage.Resource{
			Header: dnsmessage.ResourceHeader{Name: name, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET, TTL: r.ttl},
			Body:   &dnsmessage.AResource{A: b},
		})
	}
	for _, n := range r.ns {
		m.Authorities = append(m.Authorities, dnsmessage.Resource{
			Header: dnsmessage.ResourceHeader{Name: dnsmessage.MustNewName("rds.amazonaws.com."), Type: dnsmessage.TypeNS, Class: dnsmessage.ClassINET},
			Body:   &dnsmessage.NSResource{NS: dnsmessage.MustNewName(n + ".")},
		})
		if ip, ok := r.glue[n]; ok {
			var b [4]byte
			copy(b[:], net.ParseIP(ip).To4())
			m.Additionals = append(m.Additionals, dnsmessage.Resource{
				Header: dnsmessage.ResourceHeader{Name: dnsmessage.MustNewName(n + "."), Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET},
				Body:   &dnsmessage.AResource{A: b},
			})
		}
	}
	return m
}

// The walk follows a referral with glue (root to amazonaws.com), then one
// without glue (to the RDS zone, whose server names are resolved), and stops
// at the authoritative CNAME without following it.
func TestIterateFollowsReferrals(t *testing.T) {
	w := New(Config{Host: endpoint, Interval: time.Second}, slog.New(slog.DiscardHandler))
	w.roots = []string{"root:53"}
	replies := map[string]msg{
		"root:53":     {ns: []string{"ns.amazonaws.com"}, glue: map[string]string{"ns.amazonaws.com": "10.0.0.1"}},
		"10.0.0.1:53": {ns: []string{"ns-rds-1.awsdns.com", "ns-rds-2.awsdns.net"}},
		"10.0.0.2:53": {aa: true, cname: "ec2-44-194-10-91.compute-1.amazonaws.com", ttl: 5},
		"10.0.0.3:53": {aa: true, cname: "ec2-44-194-10-91.compute-1.amazonaws.com", ttl: 5},
	}
	var asked []string
	w.exchange = func(_ context.Context, server, host string, recursion bool) (dnsmessage.Message, error) {
		asked = append(asked, server)
		if recursion {
			t.Error("the walk must not ask for recursion")
		}
		r, ok := replies[server]
		if !ok {
			return dnsmessage.Message{}, errors.New("unknown server " + server)
		}
		return r.build(), nil
	}
	w.systemLookup = func(_ context.Context, host string) ([]string, error) {
		switch host {
		case "ns-rds-1.awsdns.com":
			return []string{"2600::1", "10.0.0.2"}, nil
		case "ns-rds-2.awsdns.net":
			return []string{"10.0.0.3"}, nil
		}
		return nil, errors.New("unexpected " + host)
	}
	servers, a, err := w.iterate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(servers, " ") != "10.0.0.2:53 10.0.0.3:53" {
		t.Fatalf("servers %v", servers)
	}
	if a.Key() != "44.194.10.91" || a.CNAME != "ec2-44-194-10-91.compute-1.amazonaws.com" {
		t.Fatalf("answer %+v", a)
	}
	if strings.Join(asked, " ") != "root:53 10.0.0.1:53 10.0.0.2:53" {
		t.Fatalf("asked %v", asked)
	}
}

// Cached servers that start refusing the name are dropped and found again.
func TestAuthoritativeRediscovers(t *testing.T) {
	w := New(Config{Host: endpoint, Interval: time.Second}, slog.New(slog.DiscardHandler))
	w.roots = []string{"root:53"}
	w.auth = []string{"old:53"}
	w.exchange = func(_ context.Context, server, _ string, _ bool) (dnsmessage.Message, error) {
		switch server {
		case "old:53":
			return msg{rcode: dnsmessage.RCodeRefused}.build(), nil
		case "root:53":
			return msg{aa: true, a: []string{"3.215.24.243"}, ttl: 5}.build(), nil
		}
		return dnsmessage.Message{}, errors.New("unknown " + server)
	}
	a := w.authoritative(context.Background())
	if a.Err != nil || a.Key() != "3.215.24.243" || strings.Join(w.auth, " ") != "root:53" {
		t.Fatalf("answer %+v, auth %v", a, w.auth)
	}
}

func TestSystemKeepsIPv4Only(t *testing.T) {
	w := New(Config{Host: endpoint}, slog.New(slog.DiscardHandler))
	w.systemLookup = func(context.Context, string) ([]string, error) {
		return []string{"2600:9000::1", "44.194.10.91"}, nil
	}
	if a := w.system(context.Background()); a.Key() != "44.194.10.91" {
		t.Fatalf("got %+v", a)
	}
}

// A round where the system resolver still returns the old IP while the
// authoritative servers already return the new one is the case the probe
// exists for: both answers must be logged, and only changes.
func TestRunLogsChangesPerSource(t *testing.T) {
	var logs bytes.Buffer
	w := New(Config{Host: endpoint, Interval: 10 * time.Millisecond, Public: "public:53"},
		slog.New(slog.NewTextHandler(&logs, nil)))
	w.roots = []string{"zone:53"}
	var round atomic.Int32
	w.systemLookup = func(_ context.Context, host string) ([]string, error) {
		if round.Load() < 4 {
			return []string{"44.194.10.91"}, nil
		}
		return []string{"3.215.24.243"}, nil
	}
	w.exchange = func(_ context.Context, server, host string, recursion bool) (dnsmessage.Message, error) {
		if recursion {
			if round.Add(1) == 2 {
				return dnsmessage.Message{}, errors.New("i/o timeout")
			}
			return msg{a: []string{"3.215.24.243"}, ttl: 5}.build(), nil
		}
		if round.Load() < 2 { // the public query of the same round already counted it
			return msg{aa: true, cname: "ec2-44-194-10-91.compute-1.amazonaws.com", ttl: 5}.build(), nil
		}
		return msg{aa: true, cname: "ec2-3-215-24-243.compute-1.amazonaws.com", ttl: 5}.build(), nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for round.Load() < 6 {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
	}()
	w.Run(ctx)

	out := logs.String()
	for _, want := range []string{
		`msg="endpoint DNS answer" source=system`,
		`msg="endpoint DNS answer changed" source=authoritative host=` + endpoint + ` from=44.194.10.91 to=3.215.24.243`,
		`msg="endpoint DNS answer changed" source=system host=` + endpoint + ` from=44.194.10.91 to=3.215.24.243`,
		`msg="endpoint DNS lookup failing" source=public`,
		`msg="endpoint DNS lookup recovered" source=public`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	if n := strings.Count(out, `msg="endpoint DNS answer changed" source=system`); n != 1 {
		t.Errorf("system change logged %d times, want 1:\n%s", n, out)
	}
}

func TestLocalHostOnlyUsesSystem(t *testing.T) {
	w := New(Config{Host: "postgres", Interval: 5 * time.Millisecond, Public: "public:53"}, slog.New(slog.DiscardHandler))
	var calls atomic.Int32
	w.systemLookup = func(context.Context, string) ([]string, error) { calls.Add(1); return []string{"172.18.0.2"}, nil }
	w.exchange = func(context.Context, string, string, bool) (dnsmessage.Message, error) {
		t.Error("a container name must not be sent to public DNS")
		return dnsmessage.Message{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	w.Run(ctx)
	if calls.Load() == 0 {
		t.Fatal("system resolver never called")
	}
}
