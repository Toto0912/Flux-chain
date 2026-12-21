package nftforward

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	tcpProbeMaxTickets     = 256
	tcpProbeTicketTTL      = 15 * time.Second
	tcpProbeMaxPayloadSize = 2048
	tcpProbeMaxConcurrent  = 32
)

// TcpProbeScope binds a one-time probe ticket to exact chain/round/endpoint metadata.
type TcpProbeScope struct {
	ChainID      int64  `json:"chainId"`
	DeploymentID string `json:"deploymentId"`
	Revision     int64  `json:"revision"`
	RoundID      string `json:"roundId"`
	SessionID    string `json:"session"`
	SourceNodeID int64  `json:"source"`
	DestNodeID   int64  `json:"destination"`
	SuffixKey    string `json:"suffix"`
	TargetRef    string `json:"targetRef,omitempty"`
	Nonce        string `json:"nonce"`
}

// TcpProbeGrant registers an approved next-hop or exit target for a suffix probe listener.
type TcpProbeGrant struct {
	validTarget func() bool
	session     string
	Scope       TcpProbeScope `json:"scope"`
	Ticket      string        `json:"ticket"`
	ListenPort  int           `json:"listenPort,omitempty"`
	AllowedKind string        `json:"allowedKind,omitempty"`
	NextHost    string        `json:"nextHost,omitempty"`
	NextPort    int           `json:"nextPort,omitempty"`
	TargetHost  string        `json:"targetHost,omitempty"`
	TargetPort  int           `json:"targetPort,omitempty"`
	ExpiresAt   int64         `json:"expiresAt"`
}

type tcpProbeWireRequest struct {
	Kind       string         `json:"kind"` // "TCP_LOCAL" | "TCP_CHAIN"
	Ticket     string         `json:"ticket"`
	HopTickets []string       `json:"hopTickets,omitempty"`
	HopMACs    []string       `json:"hopMACs,omitempty"`
	Scope      TcpProbeScope  `json:"scope"`
	TimeoutMs  int            `json:"timeoutMs"`
	Mac        string         `json:"mac"`
	Hops       []EndpointAddr `json:"hops,omitempty"`
}

var ErrProbeTargetChanged = errors.New("exit probe address changed")

type tcpProbeWireResponse struct {
	OK        bool   `json:"ok"`
	Phase     string `json:"phase"`
	Code      string `json:"code,omitempty"`
	LatencyMs int64  `json:"latencyMs,omitempty"`
	Reason    string `json:"reason,omitempty"`
	Mac       string `json:"mac,omitempty"`
}

// ScopedTcpProbeServer runs dedicated, ticket-authenticated TCP probe listeners
// for nftables native UDP chain suffixes. It never accepts arbitrary destinations or general proxy traffic.
type ScopedTcpProbeServer struct {
	mu        sync.Mutex
	secret    []byte
	listeners map[int]net.Listener
	grants    map[string]TcpProbeGrant
	session   string
	sem       chan struct{}
	closed    bool
}

func NewScopedTcpProbeServer(secret []byte) *ScopedTcpProbeServer {
	sCopy := append([]byte(nil), secret...)
	if len(sCopy) == 0 {
		sCopy = make([]byte, 32)
		_, _ = rand.Read(sCopy)
	}
	return &ScopedTcpProbeServer{
		secret:    sCopy,
		listeners: make(map[int]net.Listener),
		grants:    make(map[string]TcpProbeGrant),
		sem:       make(chan struct{}, tcpProbeMaxConcurrent),
	}
}

func (s *ScopedTcpProbeServer) EnsureListener(listenIP string, port int) error {
	listenIP = NormalizeAddr(listenIP)
	if port < 1 || port > 65535 {
		return fmt.Errorf("invalid tcp probe port: %d", port)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("tcp probe server closed")
	}
	if ln, exists := s.listeners[port]; exists {
		s.mu.Unlock()
		bound := ln.Addr().(*net.TCPAddr).IP
		ip := net.ParseIP(strings.TrimSpace(listenIP))
		if bound.Equal(ip) || (bound.IsUnspecified() && listenIP == "") {
			return nil
		}
		return fmt.Errorf("tcp probe port %d already bound to another address", port)
	}
	addr := net.JoinHostPort(strings.TrimSpace(listenIP), strconv.Itoa(port))
	if strings.TrimSpace(listenIP) == "" {
		addr = ":" + strconv.Itoa(port)
	}
	network := "tcp"
	if listenIP != "" {
		network = "tcp6"
		if net.ParseIP(listenIP).To4() != nil {
			network = "tcp4"
		}
	}
	ln, err := net.Listen(network, addr)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.listeners[port] = ln
	s.mu.Unlock()

	go s.acceptLoop(port, ln)
	return nil
}

func (s *ScopedTcpProbeServer) StopListener(port int) {
	s.mu.Lock()
	ln, ok := s.listeners[port]
	if ok {
		delete(s.listeners, port)
		for ticket, grant := range s.grants {
			if grant.ListenPort == port {
				delete(s.grants, ticket)
			}
		}
	}
	s.mu.Unlock()
	if ok && ln != nil {
		_ = ln.Close()
	}
}

// Start and Stop are serialized by Coordinator. Close discarded the
// old grants and listeners, so a new run can bind the same probe ports.
func (s *ScopedTcpProbeServer) reopen() {
	s.mu.Lock()
	s.closed = false
	s.mu.Unlock()
}

func (s *ScopedTcpProbeServer) Close() {
	s.mu.Lock()
	s.closed = true
	lns := make([]net.Listener, 0, len(s.listeners))
	for p, ln := range s.listeners {
		lns = append(lns, ln)
		delete(s.listeners, p)
	}
	s.grants = make(map[string]TcpProbeGrant)
	s.mu.Unlock()
	for _, ln := range lns {
		_ = ln.Close()
	}
}

// ValidateProbeDestination is applied at the control boundary, before dialing.
func ValidateProbeDestination(addr string) error {
	endpoint, err := netip.ParseAddrPort(addr)
	if err != nil || endpoint.Port() == 0 || endpoint.Addr().Zone() != "" || isForbiddenEndpointAddr(endpoint.Addr().Unmap()) {
		return errors.New("invalid probe destination")
	}
	return nil
}

func (c *Coordinator) ValidateProbeScope(scope TcpProbeScope, port int, issue bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.journalCorrupt || c.authNodeID <= 0 || c.sessionID == "" || scope.ChainID <= 0 || scope.Revision <= 0 || scope.SessionID == "" ||
		(issue && scope.DestNodeID != 0 && scope.DestNodeID != c.authNodeID) || (!issue && scope.SourceNodeID != c.authNodeID) {
		return errors.New("invalid probe scope")
	}
	for _, p := range c.state.Items {
		it := p.Item
		if it.OwnerKind == "chain" && it.OwnerID == scope.ChainID && it.Generation == scope.Revision && it.Transport == "tcp" &&
			p.State == "active" && !it.Paused && !it.Draining && c.leaseLeftLocked(p, c.wallNowMs(), c.monoNow()) > 0 && (!issue || (port > 0 && it.ProbePort == port)) {
			return nil
		}
	}
	return errors.New("probe outside active deployment")
}

// IssueGrant registers a single-use ticket bound to scope and optional approved target.
func (s *ScopedTcpProbeServer) IssueGrant(grant TcpProbeGrant) (string, error) {
	for _, end := range []EndpointAddr{{IP: grant.NextHost, Port: grant.NextPort}, {IP: grant.TargetHost, Port: grant.TargetPort}} {
		if end.IP == "" && end.Port == 0 {
			continue
		}
		ip, err := netip.ParseAddr(end.IP)
		if err != nil || ip.Zone() != "" || isForbiddenEndpointAddr(ip) || end.Port < 1 || end.Port > 65535 {
			return "", errors.New("invalid probe destination")
		}
	}
	return s.registerGrant(grant)
}

func (s *ScopedTcpProbeServer) ResetSession(session string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.session = session
	clear(s.grants)
}

func probeID(key string) string {
	sum := sha256.Sum256([]byte(key))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func (s *ScopedTcpProbeServer) registerGrant(grant TcpProbeGrant) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	for k, g := range s.grants {
		if now >= g.ExpiresAt {
			delete(s.grants, k)
		}
	}
	if len(s.grants) >= tcpProbeMaxTickets {
		return "", errors.New("tcp probe ticket capacity busy")
	}
	if s.closed {
		return "", errors.New("tcp probe server closed")
	}
	rawTok := make([]byte, 32)
	if _, err := rand.Read(rawTok); err != nil {
		return "", err
	}
	grant.session = s.session
	grant.Ticket = computeScopeMAC(s.secret, grant.Scope, s.session+":"+base64.RawURLEncoding.EncodeToString(rawTok))
	limit := now + tcpProbeTicketTTL.Milliseconds()
	if grant.ExpiresAt == 0 || grant.ExpiresAt > limit {
		grant.ExpiresAt = limit
	}
	s.grants[probeID(grant.Ticket)] = grant
	return grant.Ticket, nil
}

// ProbeLocalDuration executes a ticket-authenticated TCP_LOCAL probe and returns fractional ms latency.
func (s *ScopedTcpProbeServer) ProbeLocalDuration(ctx context.Context, addr string, scope TcpProbeScope, ticket string, timeoutMs int) (float64, string, error) {
	return s.dialAndExchange(ctx, addr, tcpProbeWireRequest{
		Kind:      "TCP_LOCAL",
		Ticket:    ticket,
		Scope:     scope,
		TimeoutMs: timeoutMs,
	}, timeoutMs)
}

// ProbeChainWithTickets executes a multi-hop TCP probe using per-hop one-time tickets.
func (s *ScopedTcpProbeServer) ProbeChainWithTickets(ctx context.Context, firstAddr string, hops []EndpointAddr, scope TcpProbeScope, ticket string, hopTickets []string, timeoutMs int) (int64, string, error) {
	lat, phase, err := s.ProbeChainDuration(ctx, firstAddr, hops, scope, ticket, hopTickets, timeoutMs)
	return maxInt64(1, int64(lat)), phase, err
}

// ProbeChainDuration executes a multi-hop TCP probe and returns fractional ms latency.
func (s *ScopedTcpProbeServer) ProbeChainDuration(ctx context.Context, firstAddr string, hops []EndpointAddr, scope TcpProbeScope, ticket string, hopTickets []string, timeoutMs int) (float64, string, error) {
	return s.dialAndExchange(ctx, firstAddr, tcpProbeWireRequest{
		Kind:       "TCP_CHAIN",
		Ticket:     ticket,
		HopTickets: hopTickets,
		Scope:      scope,
		TimeoutMs:  timeoutMs,
		Hops:       hops,
	}, timeoutMs)
}

func (s *ScopedTcpProbeServer) dialAndExchange(ctx context.Context, addr string, req tcpProbeWireRequest, timeoutMs int) (float64, string, error) {
	// Keys arrive only over the authenticated control channel. Relays forward
	// per-hop request proofs and never receive the exit response key.
	terminalKey := req.Ticket
	req.Ticket = probeID(terminalKey)
	req.Mac = computeScopeMAC([]byte(terminalKey), req.Scope, req.Kind+":"+req.Ticket)
	req.HopTickets = append([]string(nil), req.HopTickets...)
	for i, key := range req.HopTickets {
		terminalKey = key
		id := probeID(key)
		req.HopTickets[i] = id
		req.HopMACs = append(req.HopMACs, computeScopeMAC([]byte(key), req.Scope, req.Kind+":"+id))
	}
	if timeoutMs < 200 || timeoutMs > 5000 {
		timeoutMs = 3000
	}
	dialer := net.Dialer{Timeout: time.Duration(timeoutMs) * time.Millisecond}
	start := time.Now()
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return 0, "DIAL", err
	}
	defer conn.Close()
	_ = conn.SetDeadline(start.Add(time.Duration(timeoutMs) * time.Millisecond))

	rawReq, err := json.Marshal(req)
	if err != nil {
		return 0, "PREPARE", err
	}
	if _, err := conn.Write(append(rawReq, '\n')); err != nil {
		return 0, "LOCAL_ACK", err
	}

	line, err := bufio.NewReader(io.LimitReader(conn, tcpProbeMaxPayloadSize)).ReadBytes('\n')
	if err != nil {
		return 0, "LOCAL_ACK", err
	}
	var resp tcpProbeWireResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		return 0, "LOCAL_ACK", err
	}
	if !resp.OK {
		if resp.Code == "DNS_CHANGED" {
			return 0, "TARGET", ErrProbeTargetChanged
		}
		phase := resp.Phase
		if phase == "" {
			phase = "TARGET"
		}
		return 0, phase, errors.New(resp.Reason)
	}
	expectedPhase := "LOCAL_ACK"
	terminalTicket := req.Ticket
	saltPrefix := "ack:"
	if req.Kind == "TCP_CHAIN" {
		expectedPhase = "TARGET"
		saltPrefix = "target:"
		if len(req.HopTickets) > 0 {
			terminalTicket = req.HopTickets[len(req.HopTickets)-1]
		}
	}
	if resp.Phase != expectedPhase {
		return 0, expectedPhase, fmt.Errorf("unexpected probe response phase %q (want %s)", resp.Phase, expectedPhase)
	}
	expectedMac := computeScopeMAC([]byte(terminalKey), req.Scope, saltPrefix+terminalTicket)
	if resp.Mac == "" || !hmac.Equal([]byte(strings.ToLower(resp.Mac)), []byte(expectedMac)) {
		return 0, expectedPhase, errors.New("probe response authentication failed")
	}
	elapsed := float64(time.Since(start)) / float64(time.Millisecond)
	if elapsed <= 0 {
		elapsed = 0.1
	}
	return elapsed, expectedPhase, nil
}

func (s *ScopedTcpProbeServer) acceptLoop(port int, ln net.Listener) {
	defer func() {
		_ = ln.Close()
		s.mu.Lock()
		if s.listeners[port] == ln {
			delete(s.listeners, port)
		}
		s.mu.Unlock()
	}()
	delay := time.Duration(0)
	for {
		conn, err := ln.Accept()
		if err != nil {
			if temporary, ok := err.(net.Error); ok && temporary.Temporary() {
				delay = min(time.Second, delay*2+10*time.Millisecond)
				time.Sleep(delay)
				continue
			}
			return
		}
		delay = 0
		select {
		case s.sem <- struct{}{}:
			go func(c net.Conn) {
				defer func() {
					<-s.sem
					_ = c.Close()
				}()
				s.handleConn(port, c)
			}(conn)
		default:
			_ = conn.Close()
		}
	}
}

func (s *ScopedTcpProbeServer) handleConn(port int, conn net.Conn) {
	_ = conn.SetReadDeadline(time.Now().Add(1500 * time.Millisecond))
	line, err := bufio.NewReader(io.LimitReader(conn, tcpProbeMaxPayloadSize)).ReadBytes('\n')
	if err != nil {
		return
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var req tcpProbeWireRequest
	if err := json.Unmarshal(line, &req); err != nil {
		writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "PREPARE", Reason: "invalid probe frame"})
		return
	}

	grant, ok := s.consumeGrant(port, req.Kind, req.Ticket, req.Scope, req.Mac)
	if !ok {
		writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "LOCAL_ACK", Reason: "invalid or expired probe ticket"})
		return
	}

	if req.Kind == "TCP_LOCAL" {
		writeProbeResp(conn, tcpProbeWireResponse{
			OK:    true,
			Phase: "LOCAL_ACK",
			Mac:   computeScopeMAC([]byte(grant.Ticket), req.Scope, "ack:"+req.Ticket),
		})
		return
	}

	if req.Kind == "TCP_CHAIN" {
		timeout := req.TimeoutMs
		if timeout < 200 || timeout > 5000 {
			timeout = 3000
		}
		if len(req.Hops) > 0 {
			if grant.NextHost == "" || grant.NextPort <= 0 {
				writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "DIAL", Reason: "missing next-hop probe grant"})
				return
			}
			nextHop := req.Hops[0]
			if NormalizeAddr(nextHop.IP) != NormalizeAddr(grant.NextHost) || nextHop.Port != grant.NextPort {
				writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "DIAL", Reason: "next hop does not match approved probe grant"})
				return
			}
			if len(req.HopTickets) != len(req.Hops) || len(req.HopMACs) != len(req.Hops) || req.HopTickets[0] == "" {
				writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "DIAL", Reason: "missing per-hop probe ticket"})
				return
			}
			nextAddr := net.JoinHostPort(nextHop.IP, strconv.Itoa(nextHop.Port))
			d := net.Dialer{Timeout: time.Duration(timeout) * time.Millisecond}
			nc, err := d.Dial("tcp", nextAddr)
			if err != nil {
				writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "DIAL", Reason: err.Error()})
				return
			}
			defer nc.Close()
			_ = nc.SetDeadline(time.Now().Add(time.Duration(timeout) * time.Millisecond))
			fwdReq := req
			fwdReq.Hops = req.Hops[1:]
			nextTicket := req.HopTickets[0]
			fwdReq.HopTickets = req.HopTickets[1:]
			fwdReq.Ticket = nextTicket
			fwdReq.Mac = req.HopMACs[0]
			fwdReq.HopMACs = req.HopMACs[1:]
			raw, _ := json.Marshal(fwdReq)
			if _, err := nc.Write(append(raw, '\n')); err != nil {
				writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "LOCAL_ACK", Reason: err.Error()})
				return
			}
			replyLine, err := bufio.NewReader(io.LimitReader(nc, tcpProbeMaxPayloadSize)).ReadBytes('\n')
			if err != nil {
				writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "LOCAL_ACK", Reason: err.Error()})
				return
			}
			_, _ = conn.Write(replyLine)
			return
		}

		if grant.TargetHost == "" || grant.TargetPort < 1 || grant.TargetPort > 65535 {
			writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "TARGET", Reason: "exit probe target not granted"})
			return
		}
		changed := func() bool {
			if grant.validTarget == nil || grant.validTarget() {
				return false
			}
			// Older entries classify "not granted" as inconclusive too.
			writeProbeResp(conn, tcpProbeWireResponse{Phase: "TARGET", Code: "DNS_CHANGED", Reason: "exit probe target not granted: address changed"})
			return true
		}
		if changed() {
			return
		}
		targetAddr := net.JoinHostPort(grant.TargetHost, strconv.Itoa(grant.TargetPort))
		d := net.Dialer{Timeout: time.Duration(timeout) * time.Millisecond}
		tStart := time.Now()
		tc, err := d.Dial("tcp", targetAddr)
		if err == nil {
			_ = tc.Close()
		}
		if changed() {
			return
		}
		if err != nil {
			reason := "target unavailable"
			if grant.validTarget == nil {
				reason = err.Error()
			}
			writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "TARGET", Reason: reason})
			return
		}
		writeProbeResp(conn, tcpProbeWireResponse{
			OK:        true,
			Phase:     "TARGET",
			LatencyMs: maxInt64(1, time.Since(tStart).Milliseconds()),
			Mac:       computeScopeMAC([]byte(grant.Ticket), req.Scope, "target:"+req.Ticket),
		})
		return
	}

	writeProbeResp(conn, tcpProbeWireResponse{OK: false, Phase: "PREPARE", Reason: "unsupported probe kind"})
}

func (s *ScopedTcpProbeServer) consumeGrant(port int, kind string, ticket string, scope TcpProbeScope, macHex string) (TcpProbeGrant, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.grants[ticket]
	if !ok || g.session != s.session {
		return TcpProbeGrant{}, false
	}
	if g.ListenPort > 0 && g.ListenPort != port {
		return TcpProbeGrant{}, false
	}
	if g.AllowedKind != "" && g.AllowedKind != kind {
		return TcpProbeGrant{}, false
	}
	if time.Now().UnixMilli() >= g.ExpiresAt {
		return TcpProbeGrant{}, false
	}
	if g.Scope != scope {
		return TcpProbeGrant{}, false
	}
	expected := computeScopeMAC([]byte(g.Ticket), scope, kind+":"+ticket)
	if !hmac.Equal([]byte(strings.ToLower(macHex)), []byte(expected)) {
		return TcpProbeGrant{}, false
	}
	delete(s.grants, ticket)
	return g, true
}

func computeScopeMAC(secret []byte, scope TcpProbeScope, salt string) string {
	raw, _ := json.Marshal(scope)
	h := hmac.New(sha256.New, secret)
	h.Write(raw)
	h.Write([]byte("|" + salt))
	return hex.EncodeToString(h.Sum(nil))
}

func writeProbeResp(w io.Writer, resp tcpProbeWireResponse) {
	raw, _ := json.Marshal(resp)
	_, _ = w.Write(append(raw, '\n'))
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
