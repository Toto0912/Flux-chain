package socket

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-gost/x/config"
	relaylink "github.com/go-gost/x/connector/relay"
	"github.com/go-gost/x/internal/util/nftforward"
	"github.com/go-gost/x/internal/util/segment"
	"github.com/go-gost/x/internal/util/stunprobe"
	"github.com/go-gost/x/registry"
	"github.com/quic-go/quic-go"
)

// Preserve the legacy outer error. A control failure is not negative path evidence.
func segmentDataFailure(err error) bool {
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return false
	}
	var n net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH) || errors.As(err, &n) && n.Timeout()
}

type segmentEndpoint struct {
	Service, Host string
	Port          int
}
type segmentCommand struct {
	Domain                                                                                    *nftforward.ProbeTarget `json:"domain,omitempty"`
	ChainID, SourceNodeID, DestNodeID                                                         int64
	DeploymentID, RoundID, EdgeID, Kind, Transport, SourceService, TargetRef, Ticket, EchoKey string
	Endpoint                                                                                  segmentEndpoint
	TimeoutMs                                                                                 int
}

func (q segmentCommand) scope() string {
	q.Ticket = ""
	q.EchoKey = ""
	b, _ := json.Marshal(q)
	return string(b)
}

func (q segmentCommand) valid(prepare bool) bool {
	e := q.Endpoint
	if q.Domain != nil && (prepare || q.Kind != "TCP_TARGET" && q.Kind != "UDP_ECHO_TARGET") {
		return false
	}
	if q.ChainID <= 0 || q.SourceNodeID <= 0 || q.DeploymentID == "" || q.RoundID == "" || q.EdgeID == "" ||
		len(q.DeploymentID) > 64 || len(q.RoundID) > 64 || len(q.EdgeID) > 64 || q.TimeoutMs < 1000 || q.TimeoutMs > 5000 ||
		e.Port < 1 || e.Port > 65535 || len(e.Host) > 253 || e.Host == "" || strings.ContainsAny(e.Host, " /\\\t\n\r,[]") {
		return false
	}
	if ip := net.ParseIP(e.Host); ip != nil && (ip.IsUnspecified() || ip.IsMulticast()) {
		return false
	}
	prefix := fmt.Sprintf("fcx_%d_", q.ChainID)
	sourceRelay := strings.HasPrefix(q.SourceService, prefix)
	if !sourceRelay && q.SourceService != fmt.Sprintf("fc_%d_tcp", q.ChainID) {
		return false
	}
	switch q.Kind {
	case "UDP_LOCAL", "RELAY_LOCAL":
		if q.DestNodeID <= 0 || q.DestNodeID == q.SourceNodeID || !strings.HasPrefix(e.Service, prefix) || q.EchoKey != "" || q.TargetRef != "" || prepare != (q.Ticket == "") {
			return false
		}
		if q.Kind == "UDP_LOCAL" {
			return q.Transport == "udp" && strings.HasSuffix(e.Service, "_stun")
		}
		return q.Transport == "tcp" || q.Transport == "tls" || q.Transport == "quic"
	case "TCP_TARGET", "UDP_ECHO_TARGET", "STUN_TARGET":
		if prepare || !sourceRelay || q.DestNodeID != 0 || e.Service != "" || q.Ticket != "" || len(q.TargetRef) != 2 || q.TargetRef[0] != 'T' || q.TargetRef[1] < '1' || q.TargetRef[1] > '4' {
			return false
		}
		if q.Kind == "TCP_TARGET" {
			return q.Transport == "tcp" && q.EchoKey == ""
		}
		return q.Transport == "udp" && (q.Kind == "UDP_ECHO_TARGET" || q.EchoKey == "" && net.JoinHostPort(e.Host, strconv.Itoa(e.Port)) == stunprobe.GoogleAddress)
	}
	return false
}

// The config loader normalizes metadata keys on restart. Match the same
// case-insensitive semantics used by the installed fluxchain-stun handler.
func hasSegmentKey(metadata map[string]any) bool {
	for key, value := range metadata {
		if strings.EqualFold(key, "fluxchainStunKey") {
			raw, _ := value.(string)
			_, err := stunprobe.ParseKey(raw)
			return err == nil
		}
	}
	return false
}

func (q segmentCommand) managed(prepare bool) bool {
	name, node := q.SourceService, q.SourceNodeID
	if prepare {
		name, node = q.Endpoint.Service, q.DestNodeID
	}
	s := config.ServiceSnapshot(name)
	if s == nil || s.Handler == nil || s.Listener == nil || registry.ServiceRegistry().Get(name) == nil {
		if prepare {
			return false
		}
		role, listenPort, _, found := nftforward.DefaultCoordinator().FindChainService(name, q.ChainID)
		if !found {
			return false
		}
		if name == fmt.Sprintf("fc_%d_tcp", q.ChainID) {
			return role == "entry"
		}
		if q.TargetRef != "" {
			if role != "exit" {
				return false
			}
			ip := net.ParseIP(q.Endpoint.Host)
			if (strings.EqualFold(q.Endpoint.Host, "localhost") || ip != nil && ip.IsLoopback()) && listenPort == q.Endpoint.Port {
				return false
			}
			return true
		}
		return role == "relay"
	}
	_, port, err := net.SplitHostPort(s.Addr)
	if err != nil {
		return false
	}
	if prepare {
		if port != strconv.Itoa(q.Endpoint.Port) || s.Listener.Type != q.Transport {
			return false
		}
		if q.Kind == "UDP_LOCAL" {
			return s.Handler.Type == "fluxchain-stun" && hasSegmentKey(s.Handler.Metadata)
		}
	} else {
		if name == fmt.Sprintf("fc_%d_tcp", q.ChainID) {
			return s.Handler.Type == "tcp" && strings.HasPrefix(s.Handler.Chain, fmt.Sprintf("fcroute_%d_", q.ChainID))
		}
		if q.TargetRef != "" {
			if s.Handler.Chain != "" {
				return false
			}
			ip := net.ParseIP(q.Endpoint.Host)
			if (strings.EqualFold(q.Endpoint.Host, "localhost") || ip != nil && ip.IsLoopback()) && port == strconv.Itoa(q.Endpoint.Port) {
				return false
			}
		}
	}
	return s.Handler.Type == "relay" && s.Handler.Auther == fmt.Sprintf("fc_auth_%d_%d", q.ChainID, node)
}

func handleSegment(ctx context.Context, command string, data any) (any, error) {
	raw, err := json.Marshal(data)
	if err != nil || len(raw) > 4096 {
		return nil, segment.Invalid
	}
	var q segmentCommand
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	prepare := command == "PrepareChainSegmentV1"
	if decoder.Decode(&q) != nil || !q.valid(prepare) || !q.managed(prepare) || ctx.Err() != nil {
		return nil, segment.Invalid
	}
	out := map[string]any{"chainId": q.ChainID, "deploymentId": q.DeploymentID, "roundId": q.RoundID, "edgeId": q.EdgeID}
	if prepare {
		ticket, err := segment.Issue(q.Endpoint.Service, q.scope())
		if err != nil {
			return nil, err
		}
		out["ticket"] = ticket
		return out, nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(q.TimeoutMs)*time.Millisecond)
	defer cancel()
	var validate func() bool
	if q.Kind == "TCP_TARGET" || q.Kind == "UDP_ECHO_TARGET" {
		c := nftforward.DefaultCoordinator()
		if q.Domain != nil {
			d := *q.Domain
			if d.Owner.ID != q.ChainID || d.Owner.Kind != "chain" || d.Service != q.SourceService || d.Echo != (q.Kind == "UDP_ECHO_TARGET") ||
				d.Version == 0 || !d.Echo && (len(d.IDs) != 1 || d.IDs[0] != q.TargetRef) {
				return nil, segment.Invalid
			}
			host := q.Endpoint.Host
			ip, v, err := c.SnapshotTarget(d, host, q.Endpoint.Port)
			if err != nil {
				return nil, segment.Invalid
			}
			q.Endpoint.Host = ip
			out["addressVersion"] = v
			if len(d.Versions) > 0 {
				out["addressVersions"] = d.Versions
			}
			validate = func() bool {
				current, _, err := c.SnapshotTarget(d, host, q.Endpoint.Port)
				return err == nil && current == ip
			}
		} else if c.DomainExit(q.ChainID, q.SourceService) {
			return nil, segment.Invalid
		}
	}
	started := time.Now()
	phase, reused, err := q.run(ctx)
	if validate != nil && !validate() {
		return nil, segment.Invalid
	}
	out["phase"] = phase
	out["reused"] = reused
	if err == nil && ctx.Err() == nil {
		out["state"] = "UP"
		out["latencyMs"] = float64(time.Since(started)) / float64(time.Millisecond)
	} else {
		state, reason := "UNKNOWN", "AUTH_ERROR"
		var dns *net.DNSError
		var timeout net.Error
		switch {
		case errors.Is(ctx.Err(), context.Canceled):
			reason = "CANCELLED"
		case errors.As(err, &dns):
			phase = "RESOLVE"
			reason = "DNS_ERROR"
		case errors.Is(err, segment.Busy):
			reason = "BUSY"
		case errors.Is(err, syscall.ECONNREFUSED):
			state, reason = "DOWN", "REFUSED"
		case errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH):
			state, reason = "DOWN", "UNREACHABLE"
		case phase == "HANDSHAKE":
			reason = "HANDSHAKE_ERROR"
		case phase == "PREPARE":
			reason = "ECHO_CONFIG_ERROR"
		case errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout():
			state, reason = "DOWN", "PROBE_TIMEOUT"
		}
		out["state"] = state
		out["reason"] = reason
		out["phase"] = phase
	}
	return out, nil
}

func (q segmentCommand) run(ctx context.Context) (string, bool, error) {
	addr := net.JoinHostPort(q.Endpoint.Host, strconv.Itoa(q.Endpoint.Port))
	var d net.Dialer
	udpDial := func(ctx context.Context, address string) (net.Conn, error) { return d.DialContext(ctx, "udp", address) }
	switch q.Kind {
	case "TCP_TARGET":
		c, err := d.DialContext(ctx, "tcp", addr)
		if err == nil {
			c.Close()
		}
		return "TARGET", false, err
	case "STUN_TARGET":
		_, err := stunprobe.ProbeGoogle(ctx, udpDial)
		return "TARGET", false, err
	case "UDP_ECHO_TARGET":
		key, err := stunprobe.ParseEchoKey(q.EchoKey)
		if err != nil {
			return "PREPARE", false, err
		}
		_, err = stunprobe.ProbeFixedEcho(ctx, addr, key, udpDial)
		return "TARGET", false, err
	}
	req, want, err := segment.Challenge(q.Ticket, q.scope())
	if err != nil {
		return "PREPARE", false, err
	}
	var conn net.Conn
	var reused bool
	switch q.Transport {
	case "udp":
		conn, err = udpDial(ctx, addr)
	case "quic":
		conn, reused, err = segmentStream(ctx, q.DeploymentID, addr)
	default:
		conn, err = d.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return "DIAL", reused, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	deadline, _ := ctx.Deadline()
	conn.SetDeadline(deadline)
	if q.Transport == "udp" {
		if _, err = conn.Write(req); err == nil {
			var b [128]byte
			var n int
			n, err = conn.Read(b[:])
			if err == nil && !hmac.Equal(b[:n], want) {
				err = segment.Invalid
			}
		}
		return "LOCAL_ACK", false, err
	}
	// Managed listeners use the route defaults (self-signed TLS). The MAC
	// authenticates the specific service even on a shared or reused transport.
	if q.Transport == "tls" {
		t := tls.Client(conn, &tls.Config{ServerName: q.Endpoint.Host, InsecureSkipVerify: true})
		if err = t.HandshakeContext(ctx); err != nil {
			return "HANDSHAKE", false, err
		}
		return "LOCAL_ACK", false, relaylink.SegmentAck(t, req, want)
	}
	return "LOCAL_ACK", reused, relaylink.SegmentAck(conn, req, want)
}

type probeStream struct {
	quic.Stream
	session      quic.Connection
	closeSession bool
	closeOnce    sync.Once
	closeErr     error
}

func (s *probeStream) LocalAddr() net.Addr  { return s.session.LocalAddr() }
func (s *probeStream) RemoteAddr() net.Addr { return s.session.RemoteAddr() }
func (s *probeStream) Close() error {
	s.closeOnce.Do(func() {
		s.CancelRead(0)
		s.closeErr = s.Stream.Close()
		if s.closeSession {
			s.session.CloseWithError(0, "")
		}
	})
	return s.closeErr
}

var streams = map[string]quic.Connection{}
var streamMu sync.Mutex

func segmentStream(ctx context.Context, deployment, addr string) (net.Conn, bool, error) {
	host, port, _ := net.SplitHostPort(addr)
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil || len(ips) == 0 {
		return nil, false, &net.DNSError{Name: host, Err: "resolve"}
	}
	remote := net.JoinHostPort(ips[0].String(), port)
	key := deployment + "/" + remote
	streamMu.Lock()
	session := streams[key]
	if session != nil && session.Context().Err() != nil {
		delete(streams, key)
		session = nil
	}
	streamMu.Unlock()
	reused := session != nil
	oneShot := false
	if session == nil {
		fresh, err := quic.DialAddr(ctx, remote, &tls.Config{ServerName: host, InsecureSkipVerify: true, NextProtos: []string{"h3", "quic/v1"}},
			&quic.Config{KeepAlivePeriod: 10 * time.Second, Versions: []quic.Version{quic.Version1, quic.Version2}})
		if err != nil {
			return nil, false, err
		}
		streamMu.Lock()
		if session = streams[key]; session != nil && session.Context().Err() == nil {
			reused = true
			streamMu.Unlock()
			fresh.CloseWithError(0, "")
		} else if len(streams) >= 128 {
			// The cache bounds idle sessions. Active probes already have a worker slot.
			// A large deployment must still be able to check an uncached endpoint.
			session, oneShot = fresh, true
			streamMu.Unlock()
		} else {
			session = fresh
			streams[key] = session
			streamMu.Unlock()
			time.AfterFunc(15*time.Second, func() {
				streamMu.Lock()
				if streams[key] == fresh {
					delete(streams, key)
				}
				streamMu.Unlock()
				// Allow streams admitted just before eviction to finish within their own deadline.
				time.AfterFunc(5*time.Second, func() { fresh.CloseWithError(0, "") })
			})
		}
	}
	stream, err := session.OpenStreamSync(ctx)
	if err != nil {
		if oneShot {
			session.CloseWithError(0, "")
		}
		return nil, reused, err
	}
	return &probeStream{Stream: stream, session: session, closeSession: oneShot}, reused, nil
}
