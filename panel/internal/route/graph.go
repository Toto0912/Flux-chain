package route

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type Edge struct {
	ID, From, To, Source, Kind, Transport, Scope, Suffix string
	Src, Dst                                             int64
	Endpoint                                             wire.SegmentEndpoint
	Column, Ordinal                                      int
	Isolated, Shared                                     bool
	Primary, Spare                                       *Edge
}

func (e *Edge) Logical() string { return e.From + "-" + e.To }

type RouteRef struct {
	Index   int      `json:"pathIndex"`
	Name    string   `json:"pathName"`
	Links   []string `json:"links"`
	Targets []string `json:"targets"`
	ports   []int
}

func (p RouteRef) Edges(t int) []string { return append(slices.Clone(p.Links), p.Targets[t]) }

type Graph struct {
	Layout
	Vertices         []Row
	Refs             []RouteRef
	Measure          []string
	Edges            []*Edge
	ByID             map[string]*Edge
	Primary, Grouped []*Edge
}

func (g *Graph) Column(target string) int {
	if target != "" && g.Mode != "udp_stun" {
		for i, t := range g.Measure {
			if Key(g.Measurement(target)) == Key(t) {
				return i
			}
		}
	}
	return -1
}
func (g *Graph) PathPort(p int, e *Edge) int {
	if e.Kind == "UDP_LOCAL" {
		return g.Refs[p].ports[e.Column-1]
	}
	return e.Endpoint.Port
}

func Plan(l Layout) (*Graph, error) {
	g := &Graph{Layout: l, ByID: map[string]*Edge{}, Measure: l.Targets}
	if l.Mode == "udp_echo" {
		g.Measure = l.Echoes()
	} else if l.Mode == "udp_stun" {
		g.Measure = []string{"stun.l.google.com:19302"}
	}
	invalid := errors.New("部署路径或端点配置不匹配")
	count, err := Count(l.Groups)
	if err != nil || count != len(l.Paths) || l.Index() != l.Selected() || len(g.Measure) == 0 {
		return nil, invalid
	}
	vertex := func(id, kind, label string, col int, node int64) {
		v := Row{"id": id, "kind": kind, "label": label, "column": col}
		if node > 0 {
			v["nodeId"] = node
		}
		g.Vertices = append(g.Vertices, v)
	}
	vertex("E", "ENTRY", l.Name(l.Entry), 0, l.Entry)
	for j, h := range l.Groups {
		kind := "HOP"
		if j == len(l.Groups)-1 {
			kind = "EXIT"
		}
		for _, id := range h.NodeIDs {
			vertex(fmt.Sprint("N", id), kind, l.Name(id), j+1, id)
		}
	}
	for j, addr := range g.Measure {
		if l.Mode == "udp_stun" {
			addr = "Google STUN"
		}
		vertex(fmt.Sprint("T", j+1), "TARGET", addr, len(l.Groups)+1, 0)
	}
	type key struct {
		Logical, Transport, Kind, Suffix string
		Endpoint                         wire.SegmentEndpoint
	}
	physical := map[key]*Edge{}
	add := func(e Edge, prefer bool) string {
		k := key{e.Logical(), e.Transport, e.Kind, e.Suffix, e.Endpoint}
		if e.Kind == "UDP_LOCAL" {
			k.Suffix = ""
			k.Endpoint = wire.SegmentEndpoint{}
		}
		if prev := physical[k]; prev != nil {
			if e.Kind == "UDP_LOCAL" && prev.Suffix != e.Suffix {
				prev.Shared = true
				if prefer {
					prev.Source = e.Source
					prev.Suffix = e.Suffix
					prev.Endpoint = e.Endpoint
				}
			}
			prev.Isolated = prev.Isolated || e.Isolated
			return prev.ID
		}
		e.Ordinal = len(g.Edges)
		e.ID = fmt.Sprint("e", e.Ordinal)
		physical[k] = &e
		g.Edges = append(g.Edges, &e)
		g.ByID[e.ID] = &e
		return e.ID
	}
	kind, transport, scope := "RELAY_LOCAL", l.link(), "RELAY"
	if l.Protocol == "udp" {
		if l.UDP() {
			kind, transport, scope = "UDP_LOCAL", "udp", "UDP_CHANNEL"
		} else {
			scope = "COMPANION_TCP"
		}
	}
	targets, proto := "TCP_TARGET", "tcp"
	if l.Mode == "udp_echo" {
		targets, proto = "UDP_ECHO_TARGET", "udp"
	}
	if l.Mode == "udp_stun" {
		targets, proto = "STUN_TARGET", "udp"
	}
	isolated := unknownMetadata(l.Rule)
	for i, p := range l.Paths {
		ids := p.IDs()
		if !slices.Equal(ids, Combination(l.Groups, i)) || p.Name != fmt.Sprintf("fcroute_%d_%d", l.ID, i) {
			return nil, invalid
		}
		ref := RouteRef{Index: i, Name: p.Name}
		src, from, service := l.Entry, "E", l.EntryName()+"_tcp"
		for j, h := range p.Hops {
			ep := l.Find(h)
			if ep == nil || ep.ID != h.ID || ep.Port != h.Port || h.Host == "" || !strings.HasPrefix(ep.Name, fmt.Sprintf("fcx_%d_", l.ID)) {
				return nil, invalid
			}
			if l.Split() && (h.Suffix != Suffix(ids[j:]) || ep.Name != h.Service || !slices.Equal(ep.Nodes, ids[j:])) {
				return nil, invalid
			}
			dst := fmt.Sprint("N", h.ID)
			name, port := ep.Name, h.Port
			if kind == "UDP_LOCAL" || l.NFT {
				port = ep.Probe
				if port == 0 || j == 0 && h.Probe != port {
					return nil, invalid
				}
			}
			if kind == "UDP_LOCAL" {
				name += "_stun"
			}
			if port < 1 || port > 65535 {
				return nil, invalid
			}
			e := Edge{From: from, To: dst, Src: src, Dst: h.ID, Column: j + 1, Source: service, Endpoint: wire.SegmentEndpoint{Host: strings.Trim(h.Host, "[]"), Service: name, Port: port}, Kind: kind, Scope: scope, Suffix: h.Suffix, Transport: transport, Isolated: isolated}
			ref.Links = append(ref.Links, add(e, i == l.Index()))
			ref.ports = append(ref.ports, port)
			src, from, service = h.ID, dst, ep.Name
		}
		for j, t := range g.Measure {
			h, port := Split(t)
			e := Edge{From: from, To: fmt.Sprint("T", j+1), Src: src, Column: len(p.Hops) + 1, Source: service, Endpoint: wire.SegmentEndpoint{Host: h, Port: port}, Kind: targets, Scope: targets, Transport: proto}
			ref.Targets = append(ref.Targets, add(e, false))
		}
		g.Refs = append(g.Refs, ref)
	}
	g.group()
	return g, nil
}

// New endpoint semantics are never silently assumed interchangeable.
func unknownMetadata(r Row) bool {
	var m struct {
		Endpoints []Row `json:"endpoints"`
	}
	if wire.Decode([]byte(r.S("endpoint_ports_json")), &m) != nil {
		return true
	}
	for _, ep := range m.Endpoints {
		for k := range ep {
			switch k {
			case "nodeId", "name", "port", "stunPort", "suffixKey", "suffixNodeIds", "udpServiceName", "chainName", "echoHosts", "probe", "targetPorts", "domainEchoPort":
			default:
				return true
			}
		}
	}
	var paths []struct {
		Hops []Row `json:"hops"`
	}
	if wire.Decode([]byte(r.S("paths_json")), &paths) != nil {
		return true
	}
	for _, p := range paths {
		for _, ep := range p.Hops {
			for k := range ep {
				switch k {
				case "nodeId", "nodeName", "host", "port", "stunPort", "endpointName", "suffixKey":
				default:
					return true
				}
			}
		}
	}
	return false
}

func (g *Graph) group() {
	type key struct {
		Column                       int
		Src, Dst                     int64
		Host, Kind, Transport, Scope string
	}
	groups := map[key][]*Edge{}
	for _, e := range g.Edges {
		if !e.Isolated && e.Kind == "RELAY_LOCAL" && (e.Transport == "quic" && e.Scope == "RELAY" || e.Transport == "tcp" && e.Scope == "COMPANION_TCP") {
			k := key{e.Column, e.Src, e.Dst, HostKey(e.Endpoint.Host), e.Kind, e.Transport, e.Scope}
			groups[k] = append(groups[k], e)
		}
	}
	selected := map[string]bool{}
	for _, id := range g.Refs[g.Selected()].Links {
		selected[id] = true
	}
	for _, items := range groups {
		if len(items) < 2 {
			continue
		}
		primary, spare := items[0], items[1]
		for _, e := range items[1:] {
			if selected[e.ID] {
				primary, spare = e, items[0]
				break
			}
		}
		g.Grouped = append(g.Grouped, primary)
		for _, e := range items {
			e.Primary = primary
			e.Spare = spare
			e.Shared = true
		}
	}
	slices.SortFunc(g.Grouped, func(a, b *Edge) int {
		if selected[a.ID] != selected[b.ID] {
			if selected[a.ID] {
				return -1
			}
			return 1
		}
		if a.Column != b.Column {
			return a.Column - b.Column
		}
		return a.Ordinal - b.Ordinal
	})
	for _, e := range g.Edges {
		if e.Primary == nil || e.Primary == e {
			g.Primary = append(g.Primary, e)
		}
	}
}

type Reading struct {
	State  string   `json:"state"`
	MS     *float64 `json:"ms,omitempty"`
	At     int64    `json:"at"`
	Reason string   `json:"reason,omitempty"`
}

func (r Reading) Up() bool { return r.State == "UP" && r.MS != nil && *r.MS >= 0 }

type Sample struct {
	Reading
	Phase, Role string
	Reused      bool
	Versions    []uint64
}
type Results map[string]Sample

func (g *Graph) Extras(answers Results) []*Edge {
	var out []*Edge
	for _, e := range g.Grouped {
		if answers[e.ID].State == "DOWN" {
			out = append(out, e.Spare)
		}
		if len(out) == 16 {
			break
		}
	}
	return out
}
func (g *Graph) Resolve(p int, id string, results Results) (string, *Edge, Sample) {
	e := g.ByID[id]
	own, found := results[id]
	if g.PathPort(p, e) != e.Endpoint.Port {
		if own.Up() {
			return "BORROWED", e, own
		}
	} else if found {
		return "DIRECT", e, own
	} else if e.Primary != nil {
		for _, other := range []*Edge{e.Primary, e.Spare} {
			if s := results[other.ID]; s.Up() {
				return "BORROWED", other, s
			}
		}
	}
	return "UNSAMPLED", nil, Sample{}
}
