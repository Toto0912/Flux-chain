package nftforward

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestStage2ValidatePlanItemMatrix(t *testing.T) {
	base := func() PlanItem {
		return PlanItem{
			ResourceID: "fwd-1-tcp",
			OwnerKind:  "forward",
			OwnerID:    1,
			Role:       "forward",
			Engine:     EngineNftables,
			Family:     4,
			Transport:  "tcp",
			Listen:     EndpointAddr{IP: "0.0.0.0", Port: 20001},
			Targets:    []TargetSpec{{IP: "198.51.100.10", Port: 443}},
			Strategy:   "fifo",
		}
	}

	if code, err := ValidatePlanItem(base()); err != nil {
		t.Fatalf("valid v4 item failed: %s %v", code, err)
	}

	v6 := base()
	v6.Family = 6
	v6.Listen.IP = "::"
	v6.Targets = []TargetSpec{{IP: "2001:db8::10", Port: 443}}
	if code, err := ValidatePlanItem(v6); err != nil {
		t.Fatalf("valid v6 item failed: %s %v", code, err)
	}

	mapped := base()
	mapped.Targets = []TargetSpec{{IP: "::ffff:198.51.100.10", Port: 443}}
	if code, err := ValidatePlanItem(mapped); err != nil {
		t.Fatalf("valid v4-mapped item failed: %s %v", code, err)
	}

	cases := []struct {
		name   string
		mutate func(*PlanItem)
		want   string
	}{
		{"wrong_family_listen", func(p *PlanItem) { p.Listen.IP = "2001:db8::1" }, ErrCodeFamilyMismatch},
		{"wrong_family_wildcard", func(p *PlanItem) { p.Listen.IP = "::" }, ErrCodeFamilyMismatch},
		{"wrong_family_target", func(p *PlanItem) { p.Targets[0].IP = "2001:db8::2" }, ErrCodeFamilyMismatch},
		{"wrong_family_snat", func(p *PlanItem) { p.SNAT = "2001:db8::3" }, ErrCodeFamilyMismatch},
		{"wrong_family_next", func(p *PlanItem) { p.Next = &EndpointAddr{IP: "2001:db8::4", Port: 443} }, ErrCodeFamilyMismatch},
		{"wrong_family_peer", func(p *PlanItem) { p.AllowedPeers = []string{"2001:db8::5"} }, ErrCodeFamilyMismatch},
		{"unspecified_target", func(p *PlanItem) { p.Targets[0].IP = "0.0.0.0" }, ErrCodeInvalidPlan},
		{"loopback_target", func(p *PlanItem) { p.Targets[0].IP = "127.0.0.1" }, ErrCodePolicyConflict},
		{"multicast_target", func(p *PlanItem) { p.Targets[0].IP = "224.0.0.1" }, ErrCodePolicyConflict},
		{"linklocal_target", func(p *PlanItem) { p.Targets[0].IP = "169.254.1.1" }, ErrCodePolicyConflict},
		{"broadcast_target", func(p *PlanItem) { p.Targets[0].IP = "255.255.255.255" }, ErrCodePolicyConflict},
		{"loopback_next", func(p *PlanItem) { p.Next = &EndpointAddr{IP: "127.0.0.1", Port: 443} }, ErrCodePolicyConflict},
		{"bad_port_zero", func(p *PlanItem) { p.Targets[0].Port = 0 }, ErrCodeInvalidPlan},
		{"bad_port_high", func(p *PlanItem) { p.Targets[0].Port = 65536 }, ErrCodeInvalidPlan},
		{"empty_target_ip", func(p *PlanItem) { p.Targets[0].IP = "" }, ErrCodeInvalidPlan},
		{"invalid_strategy", func(p *PlanItem) { p.Strategy = "bogus" }, ErrCodeInvalidPlan},
		{"invalid_role", func(p *PlanItem) { p.Role = "unknown" }, ErrCodeInvalidPlan},
		{"domain_literal_target", func(p *PlanItem) { p.Targets[0].IP = "example.com" }, ErrCodeInvalidPlan},
	}

	for _, tc := range cases {
		it := base()
		tc.mutate(&it)
		code, err := ValidatePlanItem(it)
		if err == nil {
			t.Errorf("%s: expected error %s, got nil", tc.name, tc.want)
			continue
		}
		if code != tc.want {
			t.Errorf("%s: expected code %s, got %s (%v)", tc.name, tc.want, code, err)
		}
	}
}

func TestExitAddressChangeInvalidatesDialResult(t *testing.T) {
	srv := NewScopedTcpProbeServer(nil)
	defer srv.Close()
	addr, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := addr.Addr().(*net.TCPAddr).Port
	addr.Close()
	if err := srv.EnsureListener("127.0.0.1", port); err != nil {
		t.Fatal(err)
	}
	for _, refused := range []bool{false, true} {
		target, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		dest := target.Addr().(*net.TCPAddr).Port
		if refused {
			target.Close()
		}
		var checks atomic.Int32
		scope := TcpProbeScope{ChainID: 10, DeploymentID: "deployment", Revision: 1, RoundID: "round",
			SourceNodeID: 1, DestNodeID: 2, SuffixKey: "suffix", Nonce: "nonce"}
		ticket, err := srv.registerGrant(TcpProbeGrant{Scope: scope, TargetHost: "127.0.0.1", TargetPort: dest,
			validTarget: func() bool { return checks.Add(1) == 1 }})
		if err != nil {
			t.Fatal(err)
		}
		_, phase, err := srv.ProbeChainDuration(context.Background(), addr.Addr().String(), nil, scope, ticket, nil, 1500)
		target.Close()
		if !errors.Is(err, ErrProbeTargetChanged) || phase != "TARGET" || checks.Load() != 2 {
			t.Fatalf("refused=%t checks=%d phase=%s err=%v", refused, checks.Load(), phase, err)
		}
	}
}

func TestStage2ScopedTcpProbeAuthMatrix(t *testing.T) {
	srvA := NewScopedTcpProbeServer(nil)
	defer srvA.Close()
	srvB := NewScopedTcpProbeServer(nil)
	defer srvB.Close()

	if err := srvA.EnsureListener("127.0.0.1", 0); err == nil {
		t.Fatal("expected error for port 0")
	}

	// Pick free ports
	lnTmp1, _ := net.Listen("tcp", "127.0.0.1:0")
	portA := lnTmp1.Addr().(*net.TCPAddr).Port
	_ = lnTmp1.Close()

	lnTmp2, _ := net.Listen("tcp", "127.0.0.1:0")
	portA2 := lnTmp2.Addr().(*net.TCPAddr).Port
	_ = lnTmp2.Close()

	lnTmp3, _ := net.Listen("tcp", "127.0.0.1:0")
	portB := lnTmp3.Addr().(*net.TCPAddr).Port
	_ = lnTmp3.Close()

	targetLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer targetLn.Close()
	targetPort := targetLn.Addr().(*net.TCPAddr).Port
	go func() {
		for {
			c, err := targetLn.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	if err := srvA.EnsureListener("127.0.0.1", portA); err != nil {
		t.Fatal(err)
	}
	if err := srvA.EnsureListener("127.0.0.2", portA); err == nil {
		t.Fatal("accepted a listener for another address on the same port")
	}
	if err := srvA.EnsureListener("127.0.0.1", portA2); err != nil {
		t.Fatal(err)
	}
	if err := srvB.EnsureListener("127.0.0.1", portB); err != nil {
		t.Fatal(err)
	}

	scope := TcpProbeScope{
		ChainID: 10, DeploymentID: "dep-1", Revision: 1, RoundID: "r1",
		SourceNodeID: 1, DestNodeID: 2, SuffixKey: "s1", Nonce: "n1",
	}

	// 1. Valid TCP_LOCAL + replay rejected
	tLocal, err := srvA.IssueGrant(TcpProbeGrant{Scope: scope, ListenPort: portA, AllowedKind: "TCP_LOCAL"})
	if err != nil {
		t.Fatal(err)
	}
	// Wrong portA2 must be rejected without burning ticket
	if _, _, err := srvA.ProbeLocalDuration(context.Background(), net.JoinHostPort("127.0.0.1", itoa(portA2)), scope, tLocal, 1000); err == nil {
		t.Fatal("expected wrong listen port rejection")
	}
	// Wrong kind must be rejected
	if _, _, err := srvA.ProbeChainDuration(context.Background(), net.JoinHostPort("127.0.0.1", itoa(portA)), nil, scope, tLocal, nil, 1000); err == nil {
		t.Fatal("expected wrong allowedKind rejection")
	}
	// Valid portA succeeds
	if _, phase, err := srvA.ProbeLocalDuration(context.Background(), net.JoinHostPort("127.0.0.1", itoa(portA)), scope, tLocal, 1000); err != nil || phase != "LOCAL_ACK" {
		t.Fatalf("expected LOCAL_ACK, got phase=%s err=%v", phase, err)
	}
	// Replay must fail
	if _, _, err := srvA.ProbeLocalDuration(context.Background(), net.JoinHostPort("127.0.0.1", itoa(portA)), scope, tLocal, 1000); err == nil {
		t.Fatal("expected replay rejection")
	}

	// 2. Expired ticket rejected
	tExp, _ := srvA.IssueGrant(TcpProbeGrant{Scope: scope, ExpiresAt: time.Now().Add(-time.Second).UnixMilli()})
	if _, _, err := srvA.ProbeLocalDuration(context.Background(), net.JoinHostPort("127.0.0.1", itoa(portA)), scope, tExp, 1000); err == nil {
		t.Fatal("expected expired ticket rejection")
	}

	// 3. Relay missing NextHost grant rejected
	tNoNext, _ := srvA.IssueGrant(TcpProbeGrant{Scope: scope})
	if _, _, err := srvA.ProbeChainDuration(context.Background(), net.JoinHostPort("127.0.0.1", itoa(portA)),
		[]EndpointAddr{{IP: "127.0.0.1", Port: portB}}, scope, tNoNext, []string{"dummy"}, 1000); err == nil {
		t.Fatal("expected missing NextHost grant rejection")
	}

	// 4. Relay mismatched NextPort rejected
	tBadNext, _ := srvA.registerGrant(TcpProbeGrant{Scope: scope, NextHost: "127.0.0.1", NextPort: portB + 1})
	if _, _, err := srvA.ProbeChainDuration(context.Background(), net.JoinHostPort("127.0.0.1", itoa(portA)),
		[]EndpointAddr{{IP: "127.0.0.1", Port: portB}}, scope, tBadNext, []string{"dummy"}, 1000); err == nil {
		t.Fatal("expected mismatched NextPort rejection")
	}

	// 5. Missing HopTickets rejected (no silent reuse of req.Ticket)
	tHopA, _ := srvA.registerGrant(TcpProbeGrant{Scope: scope, NextHost: "127.0.0.1", NextPort: portB})
	if _, _, err := srvA.ProbeChainDuration(context.Background(), net.JoinHostPort("127.0.0.1", itoa(portA)),
		[]EndpointAddr{{IP: "127.0.0.1", Port: portB}}, scope, tHopA, nil, 1000); err == nil {
		t.Fatal("expected missing HopTickets rejection")
	}

	// 6. Valid 2-hop TCP_CHAIN succeeds
	tHopA2, _ := srvA.registerGrant(TcpProbeGrant{Scope: scope, NextHost: "127.0.0.1", NextPort: portB})
	tHopB2, _ := srvB.registerGrant(TcpProbeGrant{Scope: scope, TargetHost: "127.0.0.1", TargetPort: targetPort})
	if _, phase, err := srvA.ProbeChainDuration(context.Background(), net.JoinHostPort("127.0.0.1", itoa(portA)),
		[]EndpointAddr{{IP: "127.0.0.1", Port: portB}}, scope, tHopA2, []string{tHopB2}, 1500); err != nil || phase != "TARGET" {
		t.Fatalf("valid 2-hop chain failed: phase=%s err=%v", phase, err)
	}

	// 7. Tampered response MAC or Phase rejected
	fakeLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer fakeLn.Close()
	go func() {
		for i := 0; i < 2; i++ {
			c, err := fakeLn.Accept()
			if err != nil {
				return
			}
			_, _ = bufio.NewReader(io.LimitReader(c, 2048)).ReadBytes('\n')
			var resp tcpProbeWireResponse
			if i == 0 {
				resp = tcpProbeWireResponse{OK: true, Phase: "LOCAL_ACK", Mac: "deadbeef"}
			} else {
				resp = tcpProbeWireResponse{OK: true, Phase: "TARGET", Mac: computeScopeMAC([]byte("t1"), scope, "ack:t1")}
			}
			b, _ := json.Marshal(resp)
			_, _ = c.Write(append(b, '\n'))
			_ = c.Close()
		}
	}()
	if _, _, err := srvA.ProbeLocalDuration(context.Background(), fakeLn.Addr().String(), scope, "t1", 1000); err == nil || !strings.Contains(err.Error(), "authentication") {
		t.Fatalf("expected response MAC auth failure, got %v", err)
	}
	if _, _, err := srvA.ProbeLocalDuration(context.Background(), fakeLn.Addr().String(), scope, "t1", 1000); err == nil || !strings.Contains(err.Error(), "phase") {
		t.Fatalf("expected response phase failure, got %v", err)
	}
}

func itoa(v int) string {
	return net.JoinHostPort("", "")[1:] + func() string {
		b := make([]byte, 0, 8)
		if v == 0 {
			return "0"
		}
		for v > 0 {
			b = append([]byte{byte('0' + v%10)}, b...)
			v /= 10
		}
		return string(b)
	}()
}
