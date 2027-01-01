package route

import (
	"fmt"
	"slices"
	"time"

	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

const sentinel = "0.0.0.0:0"

type Resource struct {
	Node int64  `json:"node"`
	Kind string `json:"kind"`
	Name string `json:"name"`
}
type Action struct {
	Node   int64
	Method string
	Data   any
}

func (d Definition) Auther(n int64) string {
	return gost.ChainAutherName(d.ID, n, d.credentials(n).Password)
}
func (d Definition) credentials(id int64) *gost.AuthConfig {
	return &gost.AuthConfig{Username: fmt.Sprintf("fc_%d_%d", d.ID, id), Password: Hash(fmt.Sprintf("%s:flux-chain:%d:%d", d.Nodes[id].S("secret"), d.ID, id))}
}
func (d Definition) link() string {
	if d.Protocol == "udp" {
		return "tcp"
	}
	return d.Protocol
}
func relayMeta() Row { return Row{"connectTimeout": "5s", "nodelay": true} }
func udpMeta() Row   { return Row{"keepalive": true, "ttl": "60s", "readBufferSize": "65535"} }
func (d Definition) route(name string, stages []Stage, intermediate bool) *gost.ChainConfig {
	cfg := &gost.ChainConfig{Name: name}
	for i, h := range stages {
		dial := &gost.DialerConfig{Type: d.link()}
		if dial.Type == "quic" {
			dial.Metadata = Row{"keepAlive": true, "ttl": "10s"}
		}
		node := &gost.NodeConfig{Name: fmt.Sprint("node-", i), Addr: Addr(h.Host, h.Port), Connector: &gost.ConnectorConfig{Type: "relay", Auth: d.credentials(h.ID), Metadata: relayMeta()}, Dialer: dial}
		if intermediate {
			node.Name = "next-hop"
		}
		cfg.Hops = append(cfg.Hops, &gost.HopConfig{Name: fmt.Sprint("hop-", i), Nodes: []*gost.NodeConfig{node}})
	}
	return cfg
}
func single(addr string) *gost.ForwarderConfig {
	return &gost.ForwarderConfig{Nodes: []*gost.ForwardNodeConfig{{Addr: addr}}}
}
func (d Definition) TargetHealth(tcp bool, echoKey string) *gost.ForwardTargetHealthConfig {
	if tcp && d.UDP() || !tcp && (d.Protocol != "udp" || d.Mode != "udp_echo") {
		return nil
	}
	opts := &gost.ForwardTargetHealthConfig{TCP: tcp, UDPMode: "off", IntervalSeconds: max(5, min(3600, (d.Interval+500)/1000)), TimeoutSeconds: max(1, min(5, (d.Timeout+999)/1000)), TimeoutMs: d.Timeout, SwitchThresholdMs: d.Threshold}
	if !tcp {
		opts.UDPMode = "echo_fixed"
		opts.UDPEchoPort = d.Echo
		opts.UDPEchoKey = echoKey
	}
	return opts
}
func (d Definition) forwarder(tcp bool, key string, pin int) *gost.ForwarderConfig {
	f := &gost.ForwarderConfig{Selector: &gost.SelectorConfig{Strategy: d.Strategy, FailTimeout: 600 * time.Second, MaxFails: 1}}
	if d.Strategy == "latency" {
		f.Selector.Strategy = "fifo"
		pin = max(pin, 0)
	} else {
		pin = -1
		f.TargetHealth = d.TargetHealth(tcp, key)
	}
	for i, addr := range d.Targets {
		n := &gost.ForwardNodeConfig{Name: fmt.Sprint("node_", i+1), Addr: addr}
		if i == pin {
			n.Matcher = &gost.NodeMatcherConfig{Priority: 1}
		}
		f.Nodes = append(f.Nodes, n)
	}
	return f
}
func (l Layout) Relay(ep *Endpoint, pin int) gost.ServiceConfig {
	multi := l.Multi()
	final := slices.Contains(l.Groups[len(l.Groups)-1].NodeIDs, ep.ID)
	meta := relayMeta()
	s := gost.ServiceConfig{Name: ep.Name, Addr: fmt.Sprint(":", ep.Port), Handler: &gost.HandlerConfig{Type: "relay", Auther: l.Auther(ep.ID), Metadata: meta, Chain: ep.Chain}, Listener: &gost.ListenerConfig{Type: l.link()}}
	quic := l.Protocol == "quic" && l.UDP()
	if final && multi {
		meta["directProbe"] = true
	}
	if final && quic {
		if l.Mode == "udp_stun" {
			meta["udpProbeTargets"] = []string{"stun.l.google.com:19302"}
		} else {
			meta["udpProbeTargets"] = l.Echoes()
		}
	}
	if multi || quic {
		if final {
			s.Forwarder = l.forwarder(true, "", pin)
		}
	} else if l.Split() {
		s.Forwarder = single(l.egress(ep))
	}
	return s
}
func (l Layout) egress(ep *Endpoint) string {
	if next := l.Next(ep); next != nil {
		return Addr(l.Host(next.ID), next.Port)
	}
	return l.Targets[0]
}
func (l Layout) Plain(ep *Endpoint, key string, pin int) gost.ServiceConfig {
	f := single(l.egress(ep))
	if l.Multi() && len(ep.Nodes) == 1 {
		f = l.forwarder(false, key, pin)
	}
	return gost.ServiceConfig{Name: ep.UDP, Addr: fmt.Sprint(":", ep.Port), Handler: &gost.HandlerConfig{Type: "udp"}, Listener: &gost.ListenerConfig{Type: "udp", Metadata: udpMeta()}, Forwarder: f}
}
func (l Layout) Stun(ep *Endpoint, key string, listen string, domain []Row) gost.ServiceConfig {
	meta := Row{"fluxchainStunKey": l.StunKey()}
	if next := l.Next(ep); next != nil {
		meta["nextHop"] = Addr(l.Host(next.ID), next.Probe)
	} else if l.Mode == "udp_echo" {
		targets := l.Echoes()
		if len(domain) > 0 {
			meta["nftDomainTargets"] = Encode(domain)
			meta["echoFamily"] = domain[0].S("family")
		}
		meta["echoTarget"] = targets[0]
		if len(targets) > 1 {
			meta["echoTargets"] = targets
		}
		meta["udpEchoKey"] = key
	}
	return gost.ServiceConfig{Name: ep.Name + "_stun", Addr: Addr(listen, ep.Probe), Handler: &gost.HandlerConfig{Type: "fluxchain-stun", Metadata: meta}, Listener: &gost.ListenerConfig{Type: "udp", Metadata: Row{"readBufferSize": "128"}}}
}
func (l Layout) Pin(index, target int, key string) Action {
	h := l.Paths[index].Exit()
	ep := l.Find(h)
	list := []gost.ServiceConfig{l.Relay(ep, target)}
	if l.Protocol == "udp" {
		list = append(list, l.Plain(ep, key, target))
	}
	return Action{h.ID, "UpdateService", list}
}
func (l Layout) Ingress(index int, update, paused bool) Action {
	p := l.Paths[index]
	target := l.Targets[0]
	if l.Multi() {
		target = sentinel
	}
	list := []gost.ServiceConfig{}
	for _, proto := range []string{"tcp", "udp"} {
		s := gost.ServiceConfig{Name: l.EntryName() + "_" + proto, Addr: fmt.Sprint(":", l.Port), Handler: &gost.HandlerConfig{Type: proto, Chain: p.Name}, Listener: &gost.ListenerConfig{Type: proto}, Forwarder: single(target)}
		if proto == "udp" {
			s.Listener.Metadata = udpMeta()
			if l.Protocol == "udp" {
				s.Handler.Chain = ""
				s.Forwarder = single(Addr(p.Hops[0].Host, p.Hops[0].Port))
			}
		}
		if paused {
			s.Metadata = Row{"paused": true}
		}
		list = append(list, s)
	}
	method := "AddService"
	if update {
		method = "UpdateService"
	}
	return Action{l.Entry, method, list}
}

// Downstream listeners, credentials and routes must be confirmed before
// binding the public ingress. Intermediate route references are never shared
// across different suffixes on split transports.
func (l Layout) Downstream(key string) []Action {
	var actions []Action
	for _, id := range l.Members()[1:] {
		actions = append(actions, Action{id, "AddAuthers", gost.AutherConfig{Name: l.Auther(id), Auths: []*gost.AuthConfig{l.credentials(id)}}})
	}
	for _, ep := range l.Endpoints {
		if next := l.Next(ep); next != nil {
			actions = append(actions, Action{ep.ID, "AddChains", l.route(ep.Chain, []Stage{{ID: next.ID, Host: l.Host(next.ID), Port: next.Port}}, true)})
		}
	}
	sorted := slices.Clone(l.Endpoints)
	slices.SortStableFunc(sorted, func(a, b *Endpoint) int { return len(a.Nodes) - len(b.Nodes) })
	for _, ep := range sorted {
		add := func(s gost.ServiceConfig) {
			actions = append(actions, Action{ep.ID, "AddService", []gost.ServiceConfig{s}})
		}
		add(l.Relay(ep, 0))
		if l.Protocol == "udp" {
			add(l.Plain(ep, key, 0))
			if l.UDP() {
				add(l.Stun(ep, key, "", nil))
			}
		}
	}
	for _, p := range l.Paths {
		stages := p.Hops
		if l.Split() {
			stages = stages[:1]
		}
		actions = append(actions, Action{l.Entry, "AddChains", l.route(p.Name, stages, false)})
	}
	return actions
}
func (l Layout) Resources() []Resource {
	var out []Resource
	add := func(id int64, kind, name string) {
		if name != "" {
			out = append(out, Resource{id, kind, name})
		}
	}
	if !l.NFT {
		for _, proto := range []string{"tcp", "udp"} {
			add(l.Entry, "service", l.EntryName()+"_"+proto)
		}
		for _, p := range l.Paths {
			add(l.Entry, "route", p.Name)
		}
	}
	for _, ep := range l.Endpoints {
		if !l.NFT {
			add(ep.ID, "service", ep.Name)
			add(ep.ID, "service", ep.UDP)
		}
		if ep.Probe > 0 && l.UDP() {
			add(ep.ID, "service", ep.Name+"_stun")
		}
	}
	if !l.NFT {
		for _, ep := range l.Endpoints {
			add(ep.ID, "route", ep.Chain)
		}
		for _, id := range l.Members()[1:] {
			add(id, "auth", l.Auther(id))
		}
	}
	return out
}
