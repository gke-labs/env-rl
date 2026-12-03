// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package network_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agent-substrate/env/guest/network"
	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// reply is what the fake nameserver answers to one (name, type) question.
type reply struct {
	rcode dnsmessage.RCode
	a     []string // A records
	aaaa  []string // AAAA records
	cname string   // a CNAME record before the address records
	// truncUDP answers over UDP with the TC bit and no records; TCP gets the
	// full reply.
	truncUDP bool
	// truncTCP answers over TCP with the TC bit too.
	truncTCP bool
	drop     bool // no reply at all
	// spoof sends, before the real reply, a datagram with another ID, one
	// with another question, one with a CHAOS-class question and one with
	// QR=0, which the client must read past.
	spoof bool
	// garbage sends, before the real reply, a datagram too short to hold a
	// DNS header, which the client must read past.
	garbage bool
	// chaos puts the address records in the CHAOS class, which the client
	// must skip.
	chaos bool
	// upperCase echoes the question name in upper case (0x20).
	upperCase bool
}

// fakeNameserver serves scripted replies over UDP and TCP. The two
// listeners bind their own ports, so a TCP port in TIME_WAIT cannot fail
// the bind.
type fakeNameserver struct {
	mu      sync.Mutex
	replies map[string]reply // key: "name type", e.g. "a.example.com. TypeA"
	tcpHits int
	queries int
	udpPort string
	tcpPort string
}

func newFakeNameserver(t *testing.T) *fakeNameserver {
	t.Helper()
	f := &fakeNameserver{replies: map[string]reply{}}
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, f.udpPort, _ = net.SplitHostPort(udp.LocalAddr().String())
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		udp.Close()
		t.Fatal(err)
	}
	_, f.tcpPort, _ = net.SplitHostPort(tcp.Addr().String())
	t.Cleanup(func() { udp.Close(); tcp.Close() })
	go func() {
		buf := make([]byte, 65535)
		for {
			n, addr, err := udp.ReadFrom(buf)
			if err != nil {
				return
			}
			for _, out := range f.answers(buf[:n], true) {
				_, _ = udp.WriteTo(out, addr)
			}
		}
	}()
	go func() {
		for {
			c, err := tcp.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				var size uint16
				if binary.Read(r, binary.BigEndian, &size) != nil {
					return
				}
				msg := make([]byte, size)
				if _, err := io.ReadFull(r, msg); err != nil {
					return
				}
				f.mu.Lock()
				f.tcpHits++
				f.mu.Unlock()
				if outs := f.answers(msg, false); len(outs) > 0 {
					out := outs[len(outs)-1]
					_, _ = c.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(out))), out...))
				}
			}()
		}
	}()
	return f
}

func (f *fakeNameserver) set(name string, typ dnsmessage.Type, r reply) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replies[name+". "+typ.String()] = r
}

// answers returns the datagrams to send for one query: the decoys of spoof,
// then the reply.
func (f *fakeNameserver) answers(msg []byte, overUDP bool) [][]byte {
	var p dnsmessage.Parser
	h, err := p.Start(msg)
	if err != nil {
		return nil
	}
	q, err := p.Question()
	if err != nil {
		return nil
	}
	f.mu.Lock()
	f.queries++
	r, ok := f.replies[q.Name.String()+" "+q.Type.String()]
	f.mu.Unlock()
	if !ok {
		r = reply{rcode: dnsmessage.RCodeNameError}
	}
	if r.drop {
		return nil
	}
	pack := func(m dnsmessage.Message) []byte {
		b, err := m.Pack()
		if err != nil {
			panic(err)
		}
		return b
	}
	var outs [][]byte
	if r.garbage && overUDP {
		outs = append(outs, []byte{0x01, 0x02, 0x03})
	}
	if r.spoof && overUDP {
		other := q
		other.Name = dnsmessage.MustNewName("other.example.com.")
		chaosQ := q
		chaosQ.Class = dnsmessage.ClassCHAOS
		decoy := reply{a: []string{"203.0.113.66"}}
		outs = append(outs,
			pack(f.build(dnsmessage.Header{ID: h.ID + 1, Response: true}, q, decoy)),
			pack(f.build(dnsmessage.Header{ID: h.ID, Response: true}, other, decoy)),
			pack(f.build(dnsmessage.Header{ID: h.ID, Response: true}, chaosQ, decoy)),
			pack(f.build(dnsmessage.Header{ID: h.ID}, q, decoy)))
	}
	echoed := q
	if r.upperCase {
		echoed.Name = dnsmessage.MustNewName(strings.ToUpper(q.Name.String()))
	}
	hdr := dnsmessage.Header{ID: h.ID, Response: true, RCode: r.rcode}
	if (overUDP && r.truncUDP) || (!overUDP && r.truncTCP) {
		hdr.Truncated = true
		return append(outs, pack(dnsmessage.Message{Header: hdr, Questions: []dnsmessage.Question{echoed}}))
	}
	return append(outs, pack(f.build(hdr, echoed, r)))
}

func (f *fakeNameserver) build(hdr dnsmessage.Header, q dnsmessage.Question, r reply) dnsmessage.Message {
	out := dnsmessage.Message{Header: hdr, Questions: []dnsmessage.Question{q}}
	rh := dnsmessage.ResourceHeader{Name: q.Name, Class: dnsmessage.ClassINET, TTL: 5}
	if r.cname != "" {
		target := dnsmessage.MustNewName(r.cname + ".")
		out.Answers = append(out.Answers, dnsmessage.Resource{Header: rh, Body: &dnsmessage.CNAMEResource{CNAME: target}})
		rh.Name = target
	}
	if r.chaos {
		rh.Class = dnsmessage.ClassCHAOS
	}
	for _, ip := range r.a {
		var a [4]byte
		copy(a[:], net.ParseIP(ip).To4())
		out.Answers = append(out.Answers, dnsmessage.Resource{Header: rh, Body: &dnsmessage.AResource{A: a}})
	}
	for _, ip := range r.aaaa {
		var a [16]byte
		copy(a[:], net.ParseIP(ip).To16())
		out.Answers = append(out.Answers, dnsmessage.Resource{Header: rh, Body: &dnsmessage.AAAAResource{AAAA: a}})
	}
	return out
}

// newService returns a Service whose resolv.conf names 127.0.0.1, with a
// search domain the service must not add, and whose dialer sends port 53 to
// the fake nameserver.
func newService(t *testing.T, f *fakeNameserver) *network.Service {
	t.Helper()
	return newServiceWith(t, "search ns.svc.cluster.local\nnameserver 127.0.0.1\noptions ndots:5\n", map[string]*fakeNameserver{"127.0.0.1": f})
}

// newServiceWith returns a Service with the resolv.conf conf, whose dialer
// sends each nameserver IP to its fake, on the fake's UDP or TCP port. A
// nameserver with no fake refuses the dial.
func newServiceWith(t *testing.T, conf string, fakes map[string]*fakeNameserver) *network.Service {
	t.Helper()
	path := filepath.Join(t.TempDir(), "resolv.conf")
	if err := os.WriteFile(path, []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	var d net.Dialer
	return network.NewService(network.Config{
		ResolvConf: path,
		Dial: func(ctx context.Context, nw, addr string) (net.Conn, error) {
			host, _, _ := net.SplitHostPort(addr)
			f, ok := fakes[host]
			if !ok {
				return nil, fmt.Errorf("no fake nameserver at %s", host)
			}
			port := f.tcpPort
			if strings.HasPrefix(nw, "udp") {
				port = f.udpPort
			}
			return d.DialContext(ctx, nw, net.JoinHostPort("127.0.0.1", port))
		},
	})
}

func resolve(t *testing.T, s *network.Service, hosts ...string) []*ateenvv1alpha.HostResolution {
	t.Helper()
	resp, err := s.ResolveHosts(t.Context(), &ateenvv1alpha.ResolveHostsRequest{Hostnames: hosts})
	if err != nil {
		t.Fatalf("ResolveHosts(%v): %v", hosts, err)
	}
	return resp.GetResults()
}

func kind(r *ateenvv1alpha.HostResolution) string {
	switch {
	case r.GetAddresses() != nil:
		return "addresses " + strings.Join(r.GetAddresses().GetIps(), ",")
	case r.GetNxdomain() != nil:
		return "nxdomain"
	case r.GetNoRecords() != nil:
		return "no_records"
	case r.GetError() != "":
		return "error"
	}
	return "unset"
}

// TestEG31GuestResolveHosts checks EG-31: one result per hostname in request
// order, the A and AAAA records of the answers with a CNAME chain skipped,
// nxdomain, no_records, and the absolute name (no search domain).
func TestEG31GuestResolveHosts(t *testing.T) {
	f := newFakeNameserver(t)
	f.set("a.example.com", dnsmessage.TypeA, reply{a: []string{"192.0.2.1"}})
	f.set("a.example.com", dnsmessage.TypeAAAA, reply{aaaa: []string{"2001:db8::1"}})
	f.set("alias.example.com", dnsmessage.TypeA, reply{cname: "target.example.com", a: []string{"192.0.2.7"}})
	f.set("alias.example.com", dnsmessage.TypeAAAA, reply{cname: "target.example.com"})
	f.set("empty.example.com", dnsmessage.TypeA, reply{})
	f.set("empty.example.com", dnsmessage.TypeAAAA, reply{})
	s := newService(t, f)

	got := resolve(t, s, "missing.example.com", "a.example.com", "alias.example.com.", "empty.example.com")
	want := []struct{ host, kind string }{
		{"missing.example.com", "nxdomain"},
		{"a.example.com", "addresses 192.0.2.1,2001:db8::1"},
		{"alias.example.com.", "addresses 192.0.2.7"},
		{"empty.example.com", "no_records"},
	}
	if len(got) != len(want) {
		t.Fatalf("results = %v, want %d", got, len(want))
	}
	for i, w := range want {
		if got[i].GetHostname() != w.host || kind(got[i]) != w.kind {
			t.Errorf("results[%d] = %s %s, want %s %s", i, got[i].GetHostname(), kind(got[i]), w.host, w.kind)
		}
	}
}

// TestEG31GuestResolveHostsCombinesAnswers checks EG-31's combination order:
// addresses when either answer has a record, else error when either failed,
// else no_records when either is NOERROR, else nxdomain (both NXDOMAIN).
func TestEG31GuestResolveHostsCombinesAnswers(t *testing.T) {
	nx := reply{rcode: dnsmessage.RCodeNameError}
	ok := reply{}
	fail := reply{rcode: dnsmessage.RCodeServerFailure}
	cases := []struct {
		name     string
		a, aaaa  reply
		wantKind string
	}{
		{"a record and nxdomain", reply{a: []string{"192.0.2.1"}}, nx, "addresses 192.0.2.1"},
		{"aaaa record and servfail", fail, reply{aaaa: []string{"2001:db8::2"}}, "addresses 2001:db8::2"},
		{"servfail and nxdomain", fail, nx, "error"},
		{"no reply and noerror", reply{drop: true}, ok, "error"},
		{"noerror and nxdomain", ok, nx, "no_records"},
		{"nxdomain and nxdomain", nx, nx, "nxdomain"},
	}
	f := newFakeNameserver(t)
	s := newService(t, f)
	for i, tc := range cases {
		host := fmt.Sprintf("c%d.example.com", i)
		f.set(host, dnsmessage.TypeA, tc.a)
		f.set(host, dnsmessage.TypeAAAA, tc.aaaa)
		// A dropped query runs until the caller's deadline.
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		resp, err := s.ResolveHosts(ctx, &ateenvv1alpha.ResolveHostsRequest{Hostnames: []string{host}})
		cancel()
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := kind(resp.GetResults()[0]); got != tc.wantKind {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.wantKind)
		}
	}
}

// TestEG31GuestResolveHostsTCPOnTruncation checks that a truncated UDP reply
// is asked again over TCP, and the TCP reply's records are used.
func TestEG31GuestResolveHostsTCPOnTruncation(t *testing.T) {
	f := newFakeNameserver(t)
	f.set("big.example.com", dnsmessage.TypeA, reply{a: []string{"192.0.2.3"}, truncUDP: true})
	f.set("big.example.com", dnsmessage.TypeAAAA, reply{rcode: dnsmessage.RCodeNameError})
	s := newService(t, f)
	if got := kind(resolve(t, s, "big.example.com")[0]); got != "addresses 192.0.2.3" {
		t.Errorf("result = %s, want the address of the TCP reply", got)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tcpHits != 1 {
		t.Errorf("TCP queries = %d, want 1", f.tcpHits)
	}
}

// TestEG32GuestResolveHostsInvalid checks EG-32: an invalid DNS name, a
// wildcard, an IP literal or more than 256 hostnames is InvalidArgument, and
// an empty list returns an empty response without reading resolv.conf.
func TestEG32GuestResolveHostsInvalid(t *testing.T) {
	s := network.NewService(network.Config{ResolvConf: filepath.Join(t.TempDir(), "absent")})
	many := make([]string, 257)
	for i := range many {
		many[i] = fmt.Sprintf("h%d.example.com", i)
	}
	for name, hosts := range map[string][]string{
		"empty name":         {""},
		"wildcard":           {"*.example.com"},
		"any":                {"*"},
		"IPv4 literal":       {"192.0.2.1"},
		"IPv6 literal":       {"2001:db8::1"},
		"all-digit label":    {"foo.123"},
		"underscore":         {"_dmarc.example.com"},
		"hyphen at an end":   {"-a.example.com"},
		"empty label":        {"a..example.com"},
		"label over 63":      {strings.Repeat("a", 64) + ".com"},
		"name over 253":      {strings.Repeat("a.", 127) + "a"},
		"URL":                {"https://example.com"},
		"port":               {"example.com:443"},
		"257 hostnames":      many,
		"one bad among good": {"a.example.com", "bad name"},
	} {
		_, err := s.ResolveHosts(t.Context(), &ateenvv1alpha.ResolveHostsRequest{Hostnames: hosts})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want InvalidArgument", name, err)
		}
	}
	resp, err := s.ResolveHosts(t.Context(), &ateenvv1alpha.ResolveHostsRequest{})
	if err != nil || len(resp.GetResults()) != 0 {
		t.Errorf("empty list = %v, %v, want an empty response", resp, err)
	}
}

// TestEG31GuestResolveHostsTruncatedOverTCP checks that a TCP reply that is
// still truncated is an error, not an empty answer.
func TestEG31GuestResolveHostsTruncatedOverTCP(t *testing.T) {
	f := newFakeNameserver(t)
	f.set("big.example.com", dnsmessage.TypeA, reply{truncUDP: true, truncTCP: true})
	f.set("big.example.com", dnsmessage.TypeAAAA, reply{})
	if got := kind(resolve(t, newService(t, f), "big.example.com")[0]); got != "error" {
		t.Errorf("result = %s, want error", got)
	}
}

// TestEG31GuestResolveHostsMatchesTheReply checks that a reply with another
// ID, another question or QR=0 is read past, and that a question echoed in
// other case (0x20) is accepted.
func TestEG31GuestResolveHostsMatchesTheReply(t *testing.T) {
	f := newFakeNameserver(t)
	f.set("a.example.com", dnsmessage.TypeA, reply{a: []string{"192.0.2.1"}, spoof: true, upperCase: true})
	f.set("a.example.com", dnsmessage.TypeAAAA, reply{spoof: true})
	if got := kind(resolve(t, newService(t, f), "a.example.com")[0]); got != "addresses 192.0.2.1" {
		t.Errorf("result = %s, want only the real reply's address", got)
	}
}

// TestEG31GuestResolveHostsNameserverFallback checks the nameservers of
// resolv.conf in order: a SERVFAIL or an unreachable one moves to the next,
// NXDOMAIN does not, at most three are used, and comments are dropped.
func TestEG31GuestResolveHostsNameserverFallback(t *testing.T) {
	first, second, fourth := newFakeNameserver(t), newFakeNameserver(t), newFakeNameserver(t)
	conf := "# comment\nnameserver 192.0.2.10 ; first\nnameserver 192.0.2.11\nnameserver 192.0.2.12\nnameserver 192.0.2.13\n"
	s := newServiceWith(t, conf, map[string]*fakeNameserver{"192.0.2.10": first, "192.0.2.11": second, "192.0.2.13": fourth})
	first.set("x.example.com", dnsmessage.TypeA, reply{rcode: dnsmessage.RCodeServerFailure})
	first.set("x.example.com", dnsmessage.TypeAAAA, reply{rcode: dnsmessage.RCodeServerFailure})
	second.set("x.example.com", dnsmessage.TypeA, reply{a: []string{"192.0.2.5"}})
	second.set("x.example.com", dnsmessage.TypeAAAA, reply{})
	if got := kind(resolve(t, s, "x.example.com")[0]); got != "addresses 192.0.2.5" {
		t.Errorf("SERVFAIL on the first: %s, want the second's answer", got)
	}

	second.set("gone.example.com", dnsmessage.TypeA, reply{a: []string{"192.0.2.6"}})
	if got := kind(resolve(t, s, "gone.example.com")[0]); got != "nxdomain" {
		t.Errorf("NXDOMAIN on the first: %s, want nxdomain without asking the second", got)
	}

	fourth.set("only4.example.com", dnsmessage.TypeA, reply{a: []string{"192.0.2.7"}})
	first.set("only4.example.com", dnsmessage.TypeA, reply{rcode: dnsmessage.RCodeServerFailure})
	first.set("only4.example.com", dnsmessage.TypeAAAA, reply{rcode: dnsmessage.RCodeServerFailure})
	second.set("only4.example.com", dnsmessage.TypeA, reply{rcode: dnsmessage.RCodeServerFailure})
	second.set("only4.example.com", dnsmessage.TypeAAAA, reply{rcode: dnsmessage.RCodeServerFailure})
	if got := kind(resolve(t, s, "only4.example.com")[0]); got != "error" {
		t.Errorf("answer only from the fourth nameserver: %s, want error (three are used)", got)
	}
	fourth.mu.Lock()
	defer fourth.mu.Unlock()
	if fourth.queries != 0 {
		t.Errorf("the fourth nameserver got %d queries, want 0", fourth.queries)
	}
}

// TestEG31GuestResolveHostsWithoutNameserver checks that a resolv.conf with
// no nameserver is FailedPrecondition.
func TestEG31GuestResolveHostsWithoutNameserver(t *testing.T) {
	s := newServiceWith(t, "search example.com\n", nil)
	_, err := s.ResolveHosts(t.Context(), &ateenvv1alpha.ResolveHostsRequest{Hostnames: []string{"a.example.com"}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("err = %v, want FailedPrecondition", err)
	}
}

// TestEG31GuestResolveHostsCancel checks that a caller's cancellation ends a
// query that waits for a reply at once, not at the 5 s attempt timeout.
func TestEG31GuestResolveHostsCancel(t *testing.T) {
	f := newFakeNameserver(t)
	f.set("slow.example.com", dnsmessage.TypeA, reply{drop: true})
	f.set("slow.example.com", dnsmessage.TypeAAAA, reply{drop: true})
	s := newService(t, f)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(200*time.Millisecond, cancel)
	start := time.Now()
	resp, err := s.ResolveHosts(ctx, &ateenvv1alpha.ResolveHostsRequest{Hostnames: []string{"slow.example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("ResolveHosts took %v after a cancel at 200ms, want well under the 5s attempt timeout", took)
	}
	if got := kind(resp.GetResults()[0]); got != "error" {
		t.Errorf("result = %s, want error", got)
	}
}

// TestEG31GuestResolveHostsReadsPastCorruptDatagram checks that a UDP
// datagram that does not parse is read past, so the real reply is used.
func TestEG31GuestResolveHostsReadsPastCorruptDatagram(t *testing.T) {
	f := newFakeNameserver(t)
	f.set("a.example.com", dnsmessage.TypeA, reply{a: []string{"192.0.2.1"}, garbage: true})
	f.set("a.example.com", dnsmessage.TypeAAAA, reply{garbage: true})
	if got := kind(resolve(t, newService(t, f), "a.example.com")[0]); got != "addresses 192.0.2.1" {
		t.Errorf("result = %s, want the real reply's address", got)
	}
}

// TestEG31GuestResolveHostsRecordClassAndForm checks that address records
// outside the IN class are skipped, and that an IPv4-mapped AAAA record
// keeps its IPv6 form.
func TestEG31GuestResolveHostsRecordClassAndForm(t *testing.T) {
	f := newFakeNameserver(t)
	f.set("chaos.example.com", dnsmessage.TypeA, reply{a: []string{"192.0.2.8"}, chaos: true})
	f.set("chaos.example.com", dnsmessage.TypeAAAA, reply{})
	f.set("mapped.example.com", dnsmessage.TypeA, reply{})
	f.set("mapped.example.com", dnsmessage.TypeAAAA, reply{aaaa: []string{"::ffff:192.0.2.9"}})
	got := resolve(t, newService(t, f), "chaos.example.com", "mapped.example.com")
	if k := kind(got[0]); k != "no_records" {
		t.Errorf("CHAOS-class A record: %s, want no_records", k)
	}
	if k := kind(got[1]); k != "addresses ::ffff:192.0.2.9" {
		t.Errorf("IPv4-mapped AAAA record: %s, want addresses ::ffff:192.0.2.9", k)
	}
}

// TestEG31GuestResolveHostsNameserverAddresses checks that a nameserver
// line whose address does not parse (an IPv4 address with a zone, an empty
// zone) is skipped, and that an IPv6 address with a zone is used.
func TestEG31GuestResolveHostsNameserverAddresses(t *testing.T) {
	bad := newServiceWith(t, "nameserver 192.0.2.1%eth0\nnameserver fe80::1%\n", nil)
	_, err := bad.ResolveHosts(t.Context(), &ateenvv1alpha.ResolveHostsRequest{Hostnames: []string{"a.example.com"}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("only invalid nameserver lines: err = %v, want FailedPrecondition", err)
	}

	f := newFakeNameserver(t)
	f.set("a.example.com", dnsmessage.TypeA, reply{a: []string{"192.0.2.1"}})
	f.set("a.example.com", dnsmessage.TypeAAAA, reply{})
	s := newServiceWith(t, "nameserver 192.0.2.1%eth0\nnameserver fe80::1%eth0\n", map[string]*fakeNameserver{"fe80::1%eth0": f})
	if got := kind(resolve(t, s, "a.example.com")[0]); got != "addresses 192.0.2.1" {
		t.Errorf("zoned IPv6 nameserver: %s, want addresses 192.0.2.1", got)
	}
}
