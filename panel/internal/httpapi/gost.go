package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

// forwardSpec freezes the configuration used for one deployment. Re-read
// authorization, origin and operation token before committing its result.
type forwardSpec struct {
	Rule, Tunnel, Grant, Entry, Exit, Owner Row
}

func (s forwardSpec) dual() bool { return s.Tunnel.I("type") == 2 }
func (s forwardSpec) end() endpoint {
	return end(s.Rule.I("id"), s.Rule.I("user_id"), s.Grant.I("id"), s.Tunnel)
}
func (s forwardSpec) name() string { return serviceName(s.Rule, s.Grant) }
func (s forwardSpec) chain() *gost.ChainConfig {
	name := s.name()
	dialer := &gost.DialerConfig{Type: s.Tunnel.S("protocol")}
	if dialer.Type == "quic" {
		dialer.Metadata = Row{"keepAlive": true, "ttl": "10s"}
	}
	node := &gost.NodeConfig{Name: "node-" + name, Addr: net.JoinHostPort(strings.Trim(s.Tunnel.S("out_ip"), "[]"), s.Rule.S("out_port")), Interface: s.Tunnel.S("interface_name"), Dialer: dialer, Connector: &gost.ConnectorConfig{Type: "relay"}}
	return &gost.ChainConfig{Name: name + "_chains", Hops: []*gost.HopConfig{{Name: "hop-" + name, Nodes: []*gost.NodeConfig{node}}}}
}
func (s forwardSpec) forwarder(key string) *gost.ForwarderConfig {
	cfg := &gost.ForwarderConfig{TargetPolicy: s.targetPolicy(), Selector: &gost.SelectorConfig{Strategy: s.Rule.S("strategy"), MaxFails: 1, FailTimeout: 600 * time.Second}}
	if cfg.Selector.Strategy == "" {
		cfg.Selector.Strategy = "fifo"
	}
	targets := strings.Split(s.Rule.S("remote_addr"), ",")
	for i, addr := range targets {
		cfg.Nodes = append(cfg.Nodes, &gost.ForwardNodeConfig{Name: fmt.Sprintf("node_%d", i+1), Addr: strings.TrimSpace(addr)})
	}
	cfg.TargetHealth = readHealth(s.Rule).node(targets, key)
	return cfg
}
func (s forwardSpec) outgoing(key string) []gost.ServiceConfig {
	svc := gost.ServiceConfig{Name: s.name() + "_tls", Addr: ":" + s.Rule.S("out_port"), Handler: &gost.HandlerConfig{Type: "relay"}, Listener: &gost.ListenerConfig{Type: s.Tunnel.S("protocol")}, Forwarder: s.forwarder(key)}
	if nic := s.Rule.S("interface_name"); nic != "" {
		svc.Metadata = Row{"interface": nic}
	}
	return []gost.ServiceConfig{svc}
}
func (s forwardSpec) ingress(key string) []gost.ServiceConfig {
	list := make([]gost.ServiceConfig, 0, 2)
	for _, proto := range []string{"tcp", "udp"} {
		addr := net.JoinHostPort(strings.Trim(s.Tunnel.S(proto+"_listen_addr"), "[]"), s.Rule.S("in_port"))
		svc := gost.ServiceConfig{Name: s.name() + "_" + proto, Addr: addr, Limiter: s.Grant.S("speed_id"), Handler: &gost.HandlerConfig{Type: proto}, Listener: &gost.ListenerConfig{Type: proto}}
		if proto == "udp" {
			svc.Listener.Metadata = Row{"keepAlive": true, "readBufferSize": "65535"}
			if !s.dual() {
				svc.Listener.Metadata["ttl"] = "60s"
			}
		}
		if s.dual() {
			svc.Handler.Chain = s.name() + "_chains"
		} else {
			if nic := s.Rule.S("interface_name"); nic != "" {
				svc.Metadata = Row{"interface": nic}
			}
			svc.Forwarder = s.forwarder(key)
		}
		list = append(list, svc)
	}
	return list
}

func (a *App) call(ctx context.Context, id int64, kind string, in, out any) error {
	call, cancel := context.WithTimeout(ctx, session.CommandBudget(kind))
	defer cancel()
	return a.rpc(call, id, "", kind, in, out)
}
func (a *App) pauseAt(ctx context.Context, node int64, names ...string) error {
	var state map[string]string
	err := a.call(ctx, node, "ConfirmPause", gost.PauseServicesRequest{Services: names}, &state)
	if err != nil {
		return err
	}
	for _, name := range names {
		if state[name] != "stopped" && state[name] != "absent" {
			return session.ErrUnknown
		}
	}
	return nil
}
func (a *App) deleteAt(ctx context.Context, node int64, handoff bool, names ...string) error {
	e := a.call(ctx, node, "DeleteService", gost.DeleteServicesRequest{Services: names, UDPHandoff: handoff}, nil)
	if wire.Missing(e) {
		// A partial multi-delete may report the first absent name.
		if len(names) > 1 {
			for _, name := range names {
				if err := a.deleteAt(ctx, node, handoff, name); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return e
}
func (a *App) deleteChain(ctx context.Context, node int64, name string) error {
	err := a.call(ctx, node, "DeleteChains", gost.DeleteChainRequest{Chain: name}, nil)
	var re *wire.RemoteError
	if wire.Missing(err) || errors.As(err, &re) && (re.Message == "chain "+name+" not found" || re.Message == "chain not found") {
		return nil
	}
	return err
}
func (a *App) dropEnd(ctx context.Context, d endpoint, handoff bool) error {
	if e := a.deleteAt(ctx, d.Entry, handoff, d.Name+"_tcp", d.Name+"_udp"); e != nil {
		return e
	}
	if d.Exit != 0 {
		if e := a.deleteChain(ctx, d.Entry, d.Name+"_chains"); e != nil {
			return e
		}
		if e := a.deleteAt(ctx, d.Exit, false, d.Name+"_tls"); e != nil {
			return e
		}
	}
	return nil
}
func (a *App) ensureSpeed(ctx context.Context, s forwardSpec) error {
	if sid := s.Grant.I("speed_id"); sid > 0 {
		if _, err := a.speed(ctx, sid, s.Tunnel.I("id")); err != nil {
			return err
		}
		return a.pushSpeed(ctx, sid, false)
	}
	return nil
}
func (a *App) mainServices(ctx context.Context, s forwardSpec, method string) error {
	svcs := s.ingress(a.Auth.Keys.EchoKey())
	e := a.call(ctx, s.Entry.I("id"), method, svcs, nil)
	var re *wire.RemoteError
	if errors.As(e, &re) && re.Kind == "limiterMissing" && s.Grant.I("speed_id") != 0 {
		if e = a.pushSpeed(ctx, s.Grant.I("speed_id"), true); e == nil {
			e = a.call(ctx, s.Entry.I("id"), method, svcs, nil)
		}
	}
	return e
}
func (a *App) writeGost(ctx context.Context, s forwardSpec, create bool) error {
	entry, exit := s.Entry.I("id"), s.Exit.I("id")
	method := "UpdateService"
	if create {
		method = "AddService"
	}
	if s.dual() {
		chain := s.chain()
		var err error
		if create {
			err = a.call(ctx, entry, "AddChains", chain, nil)
		} else {
			err = a.call(ctx, entry, "UpdateChains", gost.UpdateChainRequest{Chain: chain.Name, Data: *chain}, nil)
		}
		if err != nil {
			return err
		}
		if err = a.call(ctx, exit, method, s.outgoing(a.Auth.Keys.EchoKey()), nil); err != nil {
			return err
		}
	}
	return a.mainServices(ctx, s, method)
}
func (a *App) resumeGost(ctx context.Context, s forwardSpec) error {
	d := s.end()
	if d.Exit != 0 {
		var ack map[string]string
		if e := a.call(ctx, d.Exit, "ResumeService", gost.ResumeServicesRequest{Services: []string{d.Name + "_tls"}}, &ack); e != nil {
			return e
		}
	}
	limiter := s.Grant.S("speed_id")
	req := gost.ResumeServicesRequest{Services: []string{d.Name + "_tcp", d.Name + "_udp"}, Limiter: &limiter}
	var ack map[string]string
	e := a.call(ctx, d.Entry, "ResumeService", req, &ack)
	var re *wire.RemoteError
	if errors.As(e, &re) && re.Kind == "limiterMissing" && limiter != "" {
		if e = a.ensureSpeed(ctx, s); e == nil {
			e = a.call(ctx, d.Entry, "ResumeService", req, &ack)
		}
	}
	if e == nil && ack["limiter"] != limiter {
		return session.ErrUnknown
	}
	return e
}
