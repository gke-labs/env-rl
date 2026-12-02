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

// Package network implements the guest's NetworkService: DNS lookups from
// inside the environment, sent straight to the nameservers of
// /etc/resolv.conf, so the answer is the one the sandbox's DNS relay gives
// now (docs/plans/egress-policy/enforcement.md).
package network

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"time"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	// maxHostnames bounds one ResolveHosts request (EG-32).
	maxHostnames = 256
	// attemptTimeout bounds one UDP or TCP exchange with one nameserver. It is
	// glibc's default resolver timeout, and the time the sandbox's DNS relay
	// gives its upstream.
	attemptTimeout = 5 * time.Second
	// udpAttempts is how often a UDP query is sent to one nameserver before
	// the next one is asked, as glibc's attempts:2.
	udpAttempts = 2
	// maxNameservers is how many nameservers of resolv.conf are used, as
	// glibc's MAXNS.
	maxNameservers = 3
	// requestTimeout bounds one ResolveHosts call.
	requestTimeout = 30 * time.Second
	// parallelism bounds the hostnames resolved at once.
	parallelism = 16
)

// DialFunc dials a nameserver, as net.Dialer.DialContext does.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// Config configures a Service.
type Config struct {
	// ResolvConf is the path of the resolver configuration that names the
	// nameservers. Empty means /etc/resolv.conf.
	ResolvConf string
	// Dial dials a nameserver. Nil means a net.Dialer. Tests point it at a
	// fake nameserver.
	Dial DialFunc
}

// Service implements ateenvv1alpha.NetworkServiceServer.
type Service struct {
	ateenvv1alpha.UnimplementedNetworkServiceServer
	resolvConf string
	dial       DialFunc
}

// NewService returns a Service for cfg.
func NewService(cfg Config) *Service {
	s := &Service{resolvConf: cfg.ResolvConf, dial: cfg.Dial}
	if s.resolvConf == "" {
		s.resolvConf = "/etc/resolv.conf"
	}
	if s.dial == nil {
		var d net.Dialer
		s.dial = d.DialContext
	}
	return s
}

// ResolveHosts resolves each hostname with an A and an AAAA query and
// combines the two answers (EG-31).
func (s *Service) ResolveHosts(ctx context.Context, req *ateenvv1alpha.ResolveHostsRequest) (*ateenvv1alpha.ResolveHostsResponse, error) {
	hosts := req.GetHostnames()
	if len(hosts) > maxHostnames {
		return nil, status.Errorf(codes.InvalidArgument, "%d hostnames, more than %d", len(hosts), maxHostnames)
	}
	names := make([]dnsmessage.Name, len(hosts))
	for i, h := range hosts {
		n, err := queryName(h)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "hostnames[%d]: %v", i, err)
		}
		names[i] = n
	}
	resp := &ateenvv1alpha.ResolveHostsResponse{Results: make([]*ateenvv1alpha.HostResolution, len(hosts))}
	if len(hosts) == 0 {
		return resp, nil
	}
	servers, err := nameservers(s.resolvConf)
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "reading the nameservers: %v", err)
	}

	// A query that runs out of this budget answers error, and the other
	// hostnames keep their results.
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	sem := make(chan struct{}, parallelism)
	var wg sync.WaitGroup
	for i := range hosts {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			var a, aaaa answer
			var both sync.WaitGroup
			both.Add(2)
			go func() { defer both.Done(); a = s.query(ctx, servers, names[i], dnsmessage.TypeA) }()
			go func() { defer both.Done(); aaaa = s.query(ctx, servers, names[i], dnsmessage.TypeAAAA) }()
			both.Wait()
			resp.Results[i] = combine(hosts[i], a, aaaa)
		}()
	}
	wg.Wait()
	return resp, nil
}

// answer is the outcome of one query.
type answer struct {
	ips   []string
	rcode dnsmessage.RCode
	err   error
}

// combine merges the A and AAAA answers of host in the order of EG-31:
// addresses when either has a record, else error when either failed, else
// no_records when either is NOERROR, else nxdomain. During a policy change
// one query can meet the old policy and the other the new one; this order
// reports nxdomain only once both see the new policy.
func combine(host string, a, aaaa answer) *ateenvv1alpha.HostResolution {
	r := &ateenvv1alpha.HostResolution{Hostname: host}
	switch {
	case len(a.ips)+len(aaaa.ips) > 0:
		r.Result = &ateenvv1alpha.HostResolution_Addresses{Addresses: &ateenvv1alpha.Addresses{Ips: append(append([]string(nil), a.ips...), aaaa.ips...)}}
	case a.err != nil || aaaa.err != nil:
		r.Result = &ateenvv1alpha.HostResolution_Error{Error: errors.Join(a.err, aaaa.err).Error()}
	case a.rcode == dnsmessage.RCodeSuccess || aaaa.rcode == dnsmessage.RCodeSuccess:
		r.Result = &ateenvv1alpha.HostResolution_NoRecords{NoRecords: &emptypb.Empty{}}
	default:
		r.Result = &ateenvv1alpha.HostResolution_Nxdomain{Nxdomain: &emptypb.Empty{}}
	}
	return r
}

// query asks each nameserver in turn until one answers with NOERROR or
// NXDOMAIN. An answer with another rcode, or no answer, is an error. Once
// ctx ends, the remaining nameservers are not asked.
func (s *Service) query(ctx context.Context, servers []string, name dnsmessage.Name, typ dnsmessage.Type) answer {
	var errs []error
	for _, server := range servers {
		if err := ctx.Err(); err != nil {
			errs = append(errs, fmt.Errorf("%s %s: %w", typ, name, err))
			break
		}
		ans, err := s.exchange(ctx, server, name, typ)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s %s via %s: %w", typ, name, server, err))
			continue
		}
		if ans.rcode != dnsmessage.RCodeSuccess && ans.rcode != dnsmessage.RCodeNameError {
			errs = append(errs, fmt.Errorf("%s %s via %s: rcode %s", typ, name, server, ans.rcode))
			continue
		}
		return ans
	}
	return answer{err: errors.Join(errs...)}
}

// exchange sends one query to server over UDP, up to udpAttempts times,
// and over TCP when the UDP reply is truncated. A TCP reply that is still
// truncated is an error, not an empty answer.
func (s *Service) exchange(ctx context.Context, server string, name dnsmessage.Name, typ dnsmessage.Type) (answer, error) {
	msg, id, err := buildQuery(name, typ)
	if err != nil {
		return answer{}, err
	}
	var reply []byte
	for range udpAttempts {
		reply, err = s.udpExchange(ctx, server, msg, id, name, typ)
		if err == nil || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		return answer{}, err
	}
	ans, truncated, err := parseReply(reply, id, name, typ)
	if err != nil || !truncated {
		return ans, err
	}
	reply, err = s.tcpExchange(ctx, server, msg)
	if err != nil {
		return answer{}, fmt.Errorf("over TCP after a truncated UDP reply: %w", err)
	}
	ans, truncated, err = parseReply(reply, id, name, typ)
	if err == nil && truncated {
		err = errors.New("the TCP reply is truncated too")
	}
	return ans, err
}

// udpExchange sends msg over UDP and returns the first reply that answers
// it: datagrams with another ID or question, and datagrams that do not
// parse, are read past until the attempt's deadline, as Go's resolver does.
func (s *Service) udpExchange(ctx context.Context, server string, msg []byte, id uint16, name dnsmessage.Name, typ dnsmessage.Type) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	conn, err := s.dial(ctx, "udp", server)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	stop, err := bindConn(ctx, conn)
	if err != nil {
		return nil, err
	}
	defer stop()
	if _, err := conn.Write(msg); err != nil {
		return nil, err
	}
	buf := make([]byte, 65535)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return nil, err
		}
		if _, _, err := parseReply(buf[:n], id, name, typ); errors.Is(err, errMismatch) {
			continue
		}
		return append([]byte(nil), buf[:n]...), nil
	}
}

// tcpExchange sends msg over TCP and reads the reply. Both carry the
// two-byte length prefix of RFC 1035 4.2.2.
func (s *Service) tcpExchange(ctx context.Context, server string, msg []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	conn, err := s.dial(ctx, "tcp", server)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	stop, err := bindConn(ctx, conn)
	if err != nil {
		return nil, err
	}
	defer stop()
	framed := binary.BigEndian.AppendUint16(nil, uint16(len(msg)))
	if _, err := conn.Write(append(framed, msg...)); err != nil {
		return nil, err
	}
	r := bufio.NewReader(conn)
	var size uint16
	if err := binary.Read(r, binary.BigEndian, &size); err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// bindConn sets conn's deadline to ctx's, and ends a blocked read or write
// as soon as ctx is cancelled, not only at the deadline. The returned stop
// releases the cancellation hook.
func bindConn(ctx context.Context, conn net.Conn) (stop func() bool, err error) {
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, err
		}
	}
	return context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) }), nil
}

func buildQuery(name dnsmessage.Name, typ dnsmessage.Type) ([]byte, uint16, error) {
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, 0, err
	}
	id := binary.BigEndian.Uint16(b[:])
	msg := dnsmessage.Message{
		Header:    dnsmessage.Header{ID: id, RecursionDesired: true},
		Questions: []dnsmessage.Question{{Name: name, Type: typ, Class: dnsmessage.ClassINET}},
	}
	out, err := msg.Pack()
	return out, id, err
}

// errMismatch marks a reply that answers another query: a datagram whose
// header does not parse, another ID, not a response, or another question.
var errMismatch = errors.New("the reply does not answer the query")

// parseReply checks that reply answers the query, and returns its rcode and
// the IN-class records of the queried type (A or AAAA) in its Answer
// section. Other records, such as the CNAMEs of a chain, are skipped. A
// truncated reply returns truncated, before its question is checked: some
// servers send a truncated reply without one.
func parseReply(reply []byte, id uint16, name dnsmessage.Name, typ dnsmessage.Type) (ans answer, truncated bool, err error) {
	var p dnsmessage.Parser
	h, err := p.Start(reply)
	if err != nil {
		return answer{}, false, fmt.Errorf("%w: parsing the header: %v", errMismatch, err)
	}
	if !h.Response || h.ID != id {
		return answer{}, false, errMismatch
	}
	if h.Truncated {
		return answer{}, true, nil
	}
	q, err := p.Question()
	if err != nil {
		return answer{}, false, fmt.Errorf("%w: %v", errMismatch, err)
	}
	// Case-insensitive: a server can echo the name with other case (0x20).
	if !strings.EqualFold(q.Name.String(), name.String()) || q.Type != typ || q.Class != dnsmessage.ClassINET {
		return answer{}, false, errMismatch
	}
	if err := p.SkipAllQuestions(); err != nil {
		return answer{}, false, fmt.Errorf("parsing the reply's questions: %w", err)
	}
	ans.rcode = h.RCode
	for {
		rh, err := p.AnswerHeader()
		if errors.Is(err, dnsmessage.ErrSectionDone) {
			return ans, false, nil
		}
		if err != nil {
			return answer{}, false, fmt.Errorf("parsing the reply's answers: %w", err)
		}
		inet := rh.Class == dnsmessage.ClassINET
		switch {
		case inet && rh.Type == dnsmessage.TypeA && typ == dnsmessage.TypeA:
			r, err := p.AResource()
			if err != nil {
				return answer{}, false, err
			}
			ans.ips = append(ans.ips, netip.AddrFrom4(r.A).String())
		case inet && rh.Type == dnsmessage.TypeAAAA && typ == dnsmessage.TypeAAAA:
			r, err := p.AAAAResource()
			if err != nil {
				return answer{}, false, err
			}
			// AddrFrom16 keeps an IPv4-mapped address as ::ffff:a.b.c.d.
			ans.ips = append(ans.ips, netip.AddrFrom16(r.AAAA).String())
		default:
			if err := p.SkipAnswer(); err != nil {
				return answer{}, false, err
			}
		}
	}
}

// queryName checks a requested hostname (EG-32) and returns it as an
// absolute DNS name: labels of 1 to 63 letters, digits and hyphens that do
// not start or end with a hyphen, at most 253 characters, and not an IP
// literal (which the last label being all digits also rules out). A
// wildcard is refused.
func queryName(host string) (dnsmessage.Name, error) {
	h := strings.TrimSuffix(host, ".")
	switch {
	case h == "":
		return dnsmessage.Name{}, errors.New("empty hostname")
	case strings.Contains(h, "*"):
		return dnsmessage.Name{}, fmt.Errorf("%q is a wildcard", host)
	case net.ParseIP(h) != nil:
		return dnsmessage.Name{}, fmt.Errorf("%q is an IP literal", host)
	case len(h) > 253:
		return dnsmessage.Name{}, fmt.Errorf("%q is longer than 253 characters", host)
	}
	labels := strings.Split(h, ".")
	for _, l := range labels {
		if !validLabel(l) {
			return dnsmessage.Name{}, fmt.Errorf("%q is not a DNS name", host)
		}
	}
	if strings.Trim(labels[len(labels)-1], "0123456789") == "" {
		return dnsmessage.Name{}, fmt.Errorf("%q is not a DNS name: its last label is all digits", host)
	}
	return dnsmessage.NewName(h + ".")
}

func validLabel(l string) bool {
	if len(l) == 0 || len(l) > 63 || l[0] == '-' || l[len(l)-1] == '-' {
		return false
	}
	for i := 0; i < len(l); i++ {
		c := l[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

// nameservers reads the first maxNameservers valid nameserver lines of a
// resolv.conf as host:53 addresses, in file order. A comment after "#" or
// ";" is dropped. An address that does not parse, such as an IPv4 address
// with a zone or an empty zone, is skipped.
func nameservers(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	for sc.Scan() && len(out) < maxNameservers {
		line, _, _ := strings.Cut(sc.Text(), "#")
		line, _, _ = strings.Cut(line, ";")
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != "nameserver" {
			continue
		}
		// An IPv6 zone, as in fe80::1%eth0, stays on the address.
		if addr, err := netip.ParseAddr(fields[1]); err == nil {
			out = append(out, netip.AddrPortFrom(addr, 53).String())
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s names no nameserver", path)
	}
	return out, nil
}
