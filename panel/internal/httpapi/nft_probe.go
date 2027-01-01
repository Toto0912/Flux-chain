package httpapi

import (
	"context"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"time"
)

func (a *App) configureProbe(b *probeCycle) error {
	var meta Row
	if wire.Decode([]byte(b.Rule.S("endpoint_ports_json")), &meta) != nil || meta.I("format") != 3 || meta.I("confirmedRevision") != b.state.rev || b.state.rev < 1 || meta.S("deploymentId") == "" {
		return store.ErrConflict
	}
	b.state.deploy = meta.S("deploymentId")
	b.captureVersions()
	if !b.UDP() {
		b.segment = b.tcpSegment
		b.verify = b.tcpRoute
	}
	return nil
}
func (b *probeCycle) issue(ctx context.Context, node int64, req wire.NFTProbeCommand) (string, error) {
	call, end := context.WithTimeout(ctx, 2*time.Second)
	defer end()
	before := time.Now()
	b.prepare.Add(1)
	req.Action = "issue"
	var r wire.NFTProbeReply
	if b.state.pinned[node] == "" {
		return "", store.ErrConflict
	}
	err := b.app.rpc(call, node, b.state.pinned[node], "NftProbeTcpSegment", req, &r)
	b.nanos.Add(int64(time.Since(before)))
	if err != nil {
		return "", err
	}
	if !b.app.current(node, b.state.pinned[node]) || r.Ticket == "" {
		return "", store.ErrConflict
	}
	return r.Ticket, nil
}
func (b *probeCycle) tcpScope(src, dst int64, suffix, target string) nft.TcpProbeScope {
	session := b.state.pinned[dst]
	if dst == 0 {
		session = b.state.pinned[src]
	}
	return nft.TcpProbeScope{ChainID: b.ID, DeploymentID: b.state.deploy, Revision: b.state.rev, RoundID: b.state.id, SessionID: session, SourceNodeID: src, DestNodeID: dst, SuffixKey: suffix, TargetRef: target, Nonce: wire.ID()}
}
func (b *probeCycle) probeTCP(ctx context.Context, src int64, req wire.NFTProbeCommand) route.Sample {
	method, phase := "NftProbeTcpSegment", "LOCAL_ACK"
	if req.Action == "probeChain" {
		method, phase = "NftProbeTcpChain", "TARGET"
	}
	call, end := context.WithTimeout(ctx, time.Duration(b.Timeout+2000)*time.Millisecond)
	defer end()
	req.TimeoutMs = b.Timeout
	var r wire.NFTProbeReply
	if b.state.pinned[src] == "" {
		return unavailable("OFFLINE")
	}
	if e := b.app.rpc(call, src, b.state.pinned[src], method, req, &r); e != nil {
		return uncertainProbe(e)
	}
	if !b.app.current(src, b.state.pinned[src]) {
		return unavailable("STALE_SESSION")
	}
	reading := route.Reading{State: r.State, Reason: r.Reason, At: millis(), MS: r.Latency}
	switch {
	case reading.Up() && r.Phase == phase && *r.Latency <= float64(b.Timeout):
	case r.State == "DOWN" && r.DataFailure && r.Latency == nil:
	case r.State == "UNKNOWN" && r.Latency == nil:
	default:
		return unavailable("BAD_REPLY")
	}
	return route.Sample{Reading: reading, Phase: r.Phase}
}

func (b *probeCycle) tcpSegment(ctx context.Context, e *route.Edge, q wire.SegmentCommand) route.Sample {
	if e.Dst == 0 {
		return b.measure(ctx, e, q)
	}
	scope := b.tcpScope(e.Src, e.Dst, e.Suffix, "")
	ticket, err := b.issue(ctx, e.Dst, wire.NFTProbeCommand{Scope: scope, AllowedKind: "TCP_LOCAL", ListenPort: e.Endpoint.Port})
	if err != nil {
		return uncertainProbe(err)
	}
	b.probes.Add(1)
	return b.probeTCP(ctx, e.Src, wire.NFTProbeCommand{Scope: scope, Action: "probeLocal", Addr: route.Addr(e.Endpoint.Host, e.Endpoint.Port), Ticket: ticket})
}

func (b *probeCycle) tcpRoute(ctx context.Context, p route.Pair) route.Reading {
	stages := b.Paths[p.Path].Hops
	if len(stages) == 0 {
		return unknown("NO_HOPS")
	}
	target := b.Measure[p.Target]
	scope := b.tcpScope(b.Entry, 0, stages[0].Suffix, target)
	tickets := make([]string, len(stages))
	hops := make([]nft.EndpointAddr, len(stages))
	for i := len(stages) - 1; i >= 0; i-- {
		h := stages[i]
		ep := b.Find(h)
		if ep == nil || ep.Probe <= 0 {
			return unknown("NO_ENDPOINT")
		}
		hops[i] = nft.EndpointAddr{IP: route.HostKey(h.Host), Port: ep.Probe}
		req := wire.NFTProbeCommand{Scope: scope, AllowedKind: "TCP_CHAIN", ListenPort: ep.Probe}
		if i == len(stages)-1 {
			req.TargetHost, req.TargetPort = route.Split(target)
			var ok bool
			req.Domain, ok = b.targetProof(h.ID, ep.Name, req.TargetHost, req.TargetPort)
			if !ok {
				return unknown("DNS_CHANGED")
			}
		} else {
			req.NextHost, req.NextPort = hops[i+1].IP, hops[i+1].Port
		}
		var err error
		if tickets[i], err = b.issue(ctx, h.ID, req); err != nil {
			return uncertainProbe(err).Reading
		}
	}
	req := wire.NFTProbeCommand{Scope: scope, Action: "probeChain", Addr: route.Addr(hops[0].IP, hops[0].Port), Ticket: tickets[0], Hops: hops[1:], HopTickets: tickets[1:]}
	return b.probeTCP(ctx, b.Entry, req).Reading
}
