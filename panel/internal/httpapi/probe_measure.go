package httpapi

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Reserve both ends together. Two cycles share a global limit. A blocked
// endpoint cannot hold a second endpoint while waiting for a free slot.
type probeSlots struct {
	sync.Mutex
	running int
	perNode map[int64]int
	changed chan struct{}
}

func newProbeSlots() probeSlots {
	return probeSlots{perNode: map[int64]int{}, changed: make(chan struct{})}
}
func (s *probeSlots) free(a, b int64) {
	s.Lock()
	defer s.Unlock()
	for _, n := range []int64{a, b} {
		if n != 0 {
			s.perNode[n]--
			if s.perNode[n] == 0 {
				delete(s.perNode, n)
			}
		}
	}
	s.running--
	close(s.changed)
	s.changed = make(chan struct{})
}
func (s *probeSlots) parallel(ctx context.Context, n int, pair func(int) (int64, int64), work func(int)) {
	var wg sync.WaitGroup
	defer wg.Wait()
	queue := make([]int, n)
	for i := range queue {
		queue[i] = i
	}
	for len(queue) > 0 && ctx.Err() == nil {
		s.Lock()
		launched := false
		if s.running < 16 {
			for at, j := range queue {
				a, b := pair(j)
				if s.perNode[a] >= 4 || s.perNode[b] >= 4 {
					continue
				}
				for _, node := range []int64{a, b} {
					if node > 0 {
						s.perNode[node]++
					}
				}
				s.running++
				queue = slices.Delete(queue, at, at+1)
				wg.Add(1)
				go func(index int) {
					defer wg.Done()
					defer s.free(a, b)
					if ctx.Err() == nil {
						work(index)
					}
				}(j)
				launched = true
				break
			}
		}
		next := s.changed
		s.Unlock()
		if !launched {
			select {
			case <-next:
			case <-ctx.Done():
				return
			}
		}
	}
}

type probeCycle struct {
	*route.Graph
	app                             *App
	run                             *probeRun
	state                           *record
	result                          route.Results
	decision                        Row
	warnings                        []string
	prepare, probes, nanos, elapsed atomic.Int64
	budget                          time.Duration
	segment                         func(context.Context, *route.Edge, wire.SegmentCommand) route.Sample
	verify                          func(context.Context, route.Pair) route.Reading
}

func unknown(reason string) route.Reading {
	return route.Reading{State: "UNKNOWN", At: millis(), Reason: reason}
}
func unavailable(reason string) route.Sample { return route.Sample{Reading: unknown(reason)} }
func uncertainProbe(err error) route.Sample {
	var r *wire.RemoteError
	if errors.As(err, &r) && r.Kind == "BUSY" || err != nil && err.Error() == "PRE_SEND_BUSY" {
		return unavailable("BUSY")
	}
	return unavailable("CONTROL_ERROR")
}
func (b *probeCycle) probe(ctx context.Context, e *route.Edge) route.Sample {
	if b.state.pinned[e.Src] == "" || e.Dst != 0 && b.state.pinned[e.Dst] == "" {
		return unavailable("OFFLINE")
	}
	q := wire.SegmentCommand{ChainID: b.ID, SourceNodeID: e.Src, DestNodeID: e.Dst, DeploymentID: b.state.deploy, RoundID: b.state.id, EdgeID: e.ID, Kind: e.Kind, Transport: e.Transport, SourceService: e.Source, Endpoint: e.Endpoint, TimeoutMs: b.Timeout}
	if e.Dst == 0 {
		q.TargetRef = e.To
		if b.NFT {
			var ok bool
			q.Domain, ok = b.targetProof(e.Src, e.Source, e.Endpoint.Host, e.Endpoint.Port)
			if !ok {
				return unavailable("DNS_CHANGED")
			}
		}
		if b.Mode == "udp_echo" {
			q.EchoKey = b.app.Auth.Keys.EchoKey()
		}
	}
	return b.segment(ctx, e, q)
}
func (b *probeCycle) measure(ctx context.Context, e *route.Edge, q wire.SegmentCommand) route.Sample {
	if e.Dst > 0 {
		var prep wire.SegmentReply
		at := time.Now()
		b.prepare.Add(1)
		child, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := b.app.rpc(child, e.Dst, b.state.pinned[e.Dst], "PrepareChainSegmentV1", q, &prep)
		cancel()
		b.nanos.Add(int64(time.Since(at)))
		if err != nil {
			return uncertainProbe(err)
		}
		if !prep.Matches(q) || prep.Ticket == "" || !b.app.current(e.Dst, b.state.pinned[e.Dst]) {
			return unavailable("PREPARE")
		}
		q.Ticket = prep.Ticket
	}
	b.probes.Add(1)
	child, cancel := context.WithTimeout(ctx, time.Duration(b.Timeout+2000)*time.Millisecond)
	defer cancel()
	var reply wire.SegmentReply
	if err := b.app.rpc(child, e.Src, b.state.pinned[e.Src], "ProbeChainSegmentV1", q, &reply); err != nil {
		return uncertainProbe(err)
	}
	if !reply.Matches(q) || !b.app.current(e.Src, b.state.pinned[e.Src]) {
		return unavailable("BAD_REPLY")
	}
	if q.Domain != nil && (q.Domain.Version != reply.AddressVersion || !slices.Equal(q.Domain.Versions, reply.AddressVersions)) {
		return unavailable("DNS_CHANGED")
	}
	r := route.Reading{State: reply.State, MS: reply.LatencyMS, At: millis(), Reason: reply.Reason}
	if !r.Up() && (r.State != "DOWN" && r.State != "UNKNOWN" || r.MS != nil) {
		return unavailable("BAD_REPLY")
	}
	return route.Sample{Reading: r, Phase: reply.Phase, Reused: reply.Reused != nil && *reply.Reused, Versions: reply.AddressVersions}
}
func (b *probeCycle) whole(ctx context.Context, p route.Pair) route.Reading {
	method := "TcpPing"
	name := b.Refs[p.Path].Name
	host, port := route.Split(b.Measure[p.Target])
	var in any = wire.TcpPingRequest{IP: host, Port: port, Chain: name, Count: 1, Timeout: b.Timeout}
	if b.UDP() {
		if b.Protocol == "quic" {
			method = "QuicUdpProbe"
			args := wire.QUICProbeRequest{Chain: name, Mode: b.Mode, Timeout: b.Timeout}
			if b.Mode == "udp_echo" {
				args.Target = b.Measure[p.Target]
				args.UdpEchoKey = b.app.Auth.Keys.EchoKey()
			}
			in = args
		} else {
			h := b.Paths[p.Path].Hops[0]
			method = "UdpStunProbe"
			in = wire.STUNProbeRequest{Address: route.Addr(h.Host, h.Probe), Key: b.StunKey(), Timeout: b.Timeout, Mode: b.Mode, TargetIndex: p.Target}
		}
	}
	var reply wire.ProbeReply
	child, cancel := context.WithTimeout(ctx, time.Duration(b.Timeout+2000)*time.Millisecond)
	defer cancel()
	err := b.app.rpc(child, b.Entry, b.state.pinned[b.Entry], method, in, &reply)
	if reply.Inconclusive || reply.Success == nil || err != nil && !reply.DataFailure {
		return unknown("CONTROL_ERROR")
	}
	if !*reply.Success {
		return route.Reading{State: "DOWN", At: millis()}
	}
	ms := reply.Latency
	if !b.UDP() {
		ms = reply.Average
	}
	if ms == nil || *ms < 0 || err != nil {
		return unknown("BAD_REPLY")
	}
	return route.Reading{State: "UP", At: millis(), MS: ms}
}
func (b *probeCycle) segments(ctx context.Context, items []*route.Edge, role string) {
	readings := make([]route.Sample, len(items))
	b.app.routes.slots.parallel(ctx, len(items), func(j int) (int64, int64) { e := items[j]; return e.Src, e.Dst }, func(j int) {
		if s, ok := b.result[items[j].ID]; ok {
			readings[j] = s
			return
		}
		at := time.Now()
		readings[j] = b.probe(ctx, items[j])
		b.elapsed.Add(int64(time.Since(at)))
	})
	for i, e := range items {
		s := readings[i]
		s.Role = role
		if s.State == "" || ctx.Err() != nil && s.State == "UNKNOWN" {
			s = unavailable("ROUND_BUDGET")
			s.Role = role
		}
		b.result[e.ID] = s
	}
}
func (b *probeCycle) operations(ctx context.Context, pairs []route.Pair) []route.Reading {
	out := make([]route.Reading, len(pairs))
	b.app.routes.slots.parallel(ctx, len(pairs), func(j int) (int64, int64) { return b.Entry, 0 }, func(i int) { out[i] = b.verify(ctx, pairs[i]) })
	for i, r := range out {
		if r.State == "" {
			out[i] = unknown("ROUND_BUDGET")
		}
	}
	return out
}
func (b *probeCycle) estimate(mean time.Duration) {
	if mean <= 0 {
		return
	}
	n := map[int64]int{}
	peak := 0
	for _, e := range b.Primary {
		n[e.Src]++
		peak = max(peak, n[e.Src])
		if e.Dst != 0 {
			n[e.Dst]++
			peak = max(peak, n[e.Dst])
		}
	}
	waves := max((peak+3)/4, (len(b.Primary)+15)/16)
	projected := mean * time.Duration(waves)
	b.decision["projectedMs"] = projected.Milliseconds()
	if projected > b.budget {
		b.warnings = append(b.warnings, "按上轮耗时预计分段任务会超出预算，未完成区段将标为未知")
	}
}
func (b *probeCycle) runChecks() *route.Verification {
	start := time.Now()
	ctx, cancel := context.WithTimeout(b.run.ctx, b.budget)
	b.segments(ctx, b.Primary, "PRIMARY")
	extra := b.Extras(b.result)
	b.segments(ctx, extra, "EXTRA")
	b.state.sampled = millis()
	over := ctx.Err() != nil
	cancel()
	d := b.decision
	d["prepares"] = b.prepare.Load()
	d["probes"] = b.probes.Load()
	d["extraCount"] = len(extra)
	d["prepareTotalMs"] = float64(b.nanos.Load()) / 1e6
	d["segmentMs"] = time.Since(start).Milliseconds()
	d["segmentBudgetMs"] = b.budget.Milliseconds()
	b.state.mean = time.Duration(b.elapsed.Load()) / time.Duration(max(1, len(b.result)))
	v := b.Decision(b.result, b.Paths[b.Selected()].Active, b.state.round)
	if over || !b.current() {
		v.Uncertain = true
		return v
	}
	check, stop := context.WithTimeout(b.run.ctx, b.budget)
	defer stop()
	v.Verify(func(pairs []route.Pair) []route.Reading { return b.operations(check, pairs) })
	if !b.current() || check.Err() != nil {
		v.Uncertain = true
	}
	// Loss of the control connection by itself does not show a data path failed.
	for _, node := range b.Paths[v.Winner.Path].IDs() {
		if b.state.pinned[node] == "" {
			v.Uncertain = true
		}
	}
	for p, r := range v.Checked {
		if p.Path == v.Current.Path && r.Up() {
			for _, s := range b.result {
				if s.State == "UNKNOWN" {
					v.Uncertain = true
					break
				}
			}
			break
		}
	}
	return v
}
