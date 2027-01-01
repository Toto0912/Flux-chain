package socket

import (
	"context"
	"errors"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/authority"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/servicestate"
	"github.com/go-gost/x/internal/util/nftforward"
	"github.com/go-gost/x/meter"
	"github.com/go-gost/x/registry"
	"github.com/go-gost/x/service"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"time"
)

// Serialisation here protects only GOST's local name/port ownership. It
// never includes a panel round trip or waiting for settlement delivery.
type runtimeEngine struct {
	manager   *authority.Manager
	collector *service.Collector
	mu        sync.Mutex
	active    map[string]string
	// Keyed by immutable physical generation, never by a reusable name.
	peers sync.Map
}

func (r *runtimeEngine) Check(x wire.ResourceCommand) error {
	if x.Scope.Object.Engine == "nftables" && x.Bundle != nil && x.Bundle.Kernel != nil {
		return nftforward.DefaultCoordinator().CheckPair(x.Scope, *x.Bundle.Kernel)
	}
	if x.Bundle == nil || x.Scope.Object.Engine != "gost" {
		return wire.ErrInvalid
	}
	for _, s := range x.Bundle.Services {
		if s.Handler == nil || s.Listener == nil || s.Metadata["paused"] == true || strings.TrimSpace(s.Name) != s.Name {
			return wire.ErrInvalid
		}
		if e := servicestate.ValidateLimiter(&s); e != nil {
			return e
		}
		addr, err := net.ResolveTCPAddr("tcp", s.Addr)
		if err != nil || addr.Port != x.Scope.Object.Port {
			return wire.ErrInvalid
		}
		entry := config.IsChainIngress(s.Name) || config.IsManagedForward(s.Name) && !strings.HasSuffix(s.Name, "_tls")
		if entry != (x.Scope.Object.Role == "entry") || !entry && s.Limiter != "" {
			return wire.ErrInvalid
		}
	}
	return nil
}
func (r *runtimeEngine) ReadBack(a wire.Authority) bool {
	p, ok := r.manager.Prepared(a.Scope)
	// An expired trial may have installed another next hop. The old
	// published digest is verified against the staged restoration, not
	// against that rejected hop. Guard.CanApply still requires the fresh
	// wallet, and install must read the live resources back before ACK.
	if x := p.Staged; a.Permit.Mode == wire.Candidate && x != nil && x.Route != nil && x.Route.Restore && x.Scope == a.Scope && x.Step.OpID == a.Step.OpID {
		if p.Retired || p.Hold != "" || p.DrainUntil > 0 || x.Bundle == nil || x.Bundle.Digest() != a.Scope.ConfigDigest || !slices.Equal(a.Meters, x.Meters) {
			return false
		}
		return r.CheckRoute(*x, wire.Authority{}) == nil
	}
	if !ok || p.Retired || p.Hold != "" || p.Command.Bundle == nil || p.Command.Bundle.Digest() != a.Scope.ConfigDigest || !slices.Equal(a.Meters, p.Command.Meters) {
		return false
	}
	if a.Scope.Object.Engine == "nftables" {
		return r.Check(p.Command) == nil
	}
	if r.Check(p.Command) != nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range p.Command.Bundle.Services {
		svc := &p.Command.Bundle.Services[i]
		if name := svc.Name; registry.ServiceRegistry().Get(name) != nil {
			if r.active[name] != a.Scope.Key() || !servicestate.Matches(svc) {
				return false
			}
		} else if p.DrainUntil > 0 {
			return false
		}
	}
	return true
}
func (r *runtimeEngine) Inspect(a wire.Authority) (bool, string) {
	p, ok := r.manager.Prepared(a.Scope)
	if !ok || p.Retired || p.Command.Bundle == nil {
		return false, "unverified"
	}
	if a.Scope.Object.Engine == "nftables" {
		if _, err := r.KernelEvidence(a.Scope); err != nil {
			return false, "unverified"
		}
		return true, ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inspect(a.Scope, p)
}
func (r *runtimeEngine) inspect(s wire.Scope, p authority.Prepared) (bool, string) {
	for i := range p.Command.Bundle.Services {
		c := &p.Command.Bundle.Services[i]
		if registry.ServiceRegistry().Get(c.Name) == nil {
			return false, "missing"
		}
		if r.active[c.Name] != s.Key() || !servicestate.Matches(c) {
			return false, "configuration"
		}
	}
	for _, m := range p.Command.Meters {
		v, ok := r.collector.Book.State(m.Stream)
		if !ok || v.Meter != m || !v.Running || v.Gap != nil || v.Ended {
			return false, "meter"
		}
	}
	return true, ""
}
func ensureBundle(b wire.Bundle) error {
	for _, v := range b.Authers {
		if registry.AutherRegistry().IsRegistered(v.Name) {
			found := false
			for _, u := range config.Global().Authers {
				if u.Name == v.Name && wire.Fingerprint("auth", u) == wire.Fingerprint("auth", v) {
					found = true
					break
				}
			}
			if !found {
				return wire.ErrConflict
			}
			continue
		}
		if e := persistAuxiliary("AddAuthers", func() error { return createAuther(createAutherRequest{Data: v}) }); e != nil {
			return e
		}
	}
	for _, v := range b.Chains {
		if registry.ChainRegistry().IsRegistered(v.Name) {
			same := false
			for _, u := range config.Global().Chains {
				if u.Name == v.Name && wire.Fingerprint("chain", u) == wire.Fingerprint("chain", v) {
					same = true
					break
				}
			}
			if same {
				continue
			}
			if e := persistAuxiliary("UpdateChains", func() error { return updateChain(updateChainRequest{Chain: v.Name, Data: v}) }); e != nil {
				return e
			}
		} else if e := persistAuxiliary("AddChains", func() error { return createChain(createChainRequest{Data: v}) }); e != nil {
			return e
		}
	}
	return nil
}
func (r *runtimeEngine) Install(a wire.Authority, w wire.Wallet, until int64, fence func() bool) (string, error) {
	s := a.Scope
	p, ok := r.manager.Prepared(s)
	if !ok || p.Hold != "" || p.Retired || !slices.Equal(p.Command.Meters, a.Meters) || p.Command.Bundle == nil {
		return "", wire.ErrRestricted
	}
	if s.Object.Engine == "nftables" {
		proof, e := nftforward.DefaultCoordinator().InstallPair(a, *p.Command.Bundle.Kernel, w, until, r.manager.Clock, fence, p.Command.Route)
		if e != nil {
			slog.Warn("kernel authority pending", "owner", s.Owner.Key(), "phase", a.Permit.Mode, "reason", e)
		}
		return proof, e
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active == nil {
		r.active = map[string]string{}
	}
	if !fence() || r.manager.Clock() >= until {
		return "", wire.ErrRestricted
	}
	b := p.Command.Bundle
	for _, n := range b.Names() {
		if k := r.active[n]; k != "" && k != s.Key() {
			return "", wire.ErrConflict
		}
		if registry.ServiceRegistry().Get(n) != nil && r.active[n] == "" {
			return "", wire.ErrConflict
		}
	}
	if err := r.Check(p.Command); err != nil {
		return "", err
	}
	for _, m := range a.Meters {
		price := a.Price
		if v, known := r.collector.Book.State(m.Stream); known {
			if v.Meter != m || v.Price.PricingRev < a.Price.PricingRev {
				return "", wire.ErrReconcile
			}
			price = v.Price
		}
		t, err := meter.FromWallet(m, price, s.PolicyEpoch, w)
		if err != nil {
			return "", err
		}
		if err = r.collector.Arm(m, t, 0); err != nil {
			return "", err
		}
	}
	existing, _ := r.inspect(s, p)
	if !existing {
		if p.DrainUntil > 0 || a.Permit.DrainUntil > 0 {
			return "", wire.ErrRestricted
		}
		if e := ensureBundle(*b); e != nil {
			return "", e
		}
		cfgs := make([]config.ServiceConfig, len(b.Services))
		for i := range b.Services {
			cfgs[i] = *config.CloneService(&b.Services[i])
		}
		if e := servicestate.Install(cfgs, fence); e != nil {
			return "", fmt.Errorf("install: %w", e)
		}
		for _, n := range b.Names() {
			r.active[n] = s.Key()
		}
	}
	if active, why := r.inspect(s, p); !active || !fence() {
		if existing && active {
			// No listener was installed. The original guard still owns
			// its deadline; a concurrent restriction follows the same lock.
			return "", wire.ErrReconcile
		}
		_, _ = r.stop(s, p, false)
		return "", fmt.Errorf("readback %s: %w", why, wire.ErrReconcile)
	}
	var peers []liveService
	for _, n := range b.Names() {
		if instance, ok := registry.ServiceRegistry().Get(n).(liveService); ok {
			peers = append(peers, instance)
		}
	}
	r.peers.Store(s.Key(), peers)
	return wire.Fingerprint("live", []any{s, b.Digest(), a.Meters}), nil
}

// RestartFenced is read-only. The authority manager verifies the original
// renewal and holds the generation lock. Any missing accounting evidence
// or ambiguous physical ownership keeps the original operation pending.
func (r *runtimeEngine) RestartFenced(a wire.Authority) bool {
	p, ok := r.manager.Prepared(a.Scope)
	if !ok || p.Retired || p.Hold != "" || p.DrainUntil != 0 || p.Command.Bundle.Digest() != a.Scope.ConfigDigest || !slices.Equal(p.Command.Meters, a.Meters) {
		return false
	}
	for _, binding := range a.Meters {
		v, found := r.collector.Book.State(binding.Stream)
		if !found || v.Meter != binding || v.Running || v.Gap != nil || v.Ended {
			return false
		}
	}
	b := p.Command.Bundle
	if a.Scope.Object.Engine == "nftables" {
		return b.Kernel != nil && nftforward.DefaultCoordinator().RestartFenced(a.Scope, *b.Kernel)
	}
	if a.Scope.Object.Engine != "gost" || len(b.Services) == 0 {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range b.Services {
		name := b.Services[i].Name
		if r.active[name] != "" || registry.ServiceRegistry().Get(name) != nil {
			return false
		}
	}
	return true
}

func (r *runtimeEngine) Retain(old wire.Authority, attempted wire.Step, until int64) bool {
	if old.Scope.Object.Engine == "nftables" {
		p, ok := r.manager.Prepared(old.Scope)
		return ok && p.Command.Bundle.Kernel != nil && nftforward.DefaultCoordinator().RetainPair(old.Scope, *p.Command.Bundle.Kernel, old.Step.CommandID, attempted.CommandID, until, r.manager.Clock)
	}
	live, _ := r.Inspect(old)
	return live && r.manager.Clock() < until
}

type liveService interface {
	Interrupt()
	Connections() *service.TCPConnections
	TrafficTail() *service.TrafficTail
}

func (r *runtimeEngine) Stop(x wire.Restriction) (string, error) {
	// Many accounts close together at midnight. Stop acceptance and
	// existing peers without waiting on other listeners' disk writes.
	if v, ok := r.peers.Load(x.Scope.Key()); ok {
		for _, group := range v.([]liveService) {
			group.Interrupt()
		}
	}
	p, ok := r.manager.Prepared(x.Scope)
	if !ok || p.Command.Bundle == nil {
		return "", wire.ErrReconcile
	}
	if x.Scope.Object.Engine == "nftables" {
		return nftforward.DefaultCoordinator().BlockPair(x.Scope, p.Command)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stop(x.Scope, p, false)
}
func (r *runtimeEngine) stop(s wire.Scope, p authority.Prepared, remove bool) (string, error) {
	var list []string
	var tails []*service.TrafficTail
	for _, n := range p.Command.Bundle.Names() {
		if key := r.active[n]; key != "" && key != s.Key() {
			continue
		}
		if v := registry.ServiceRegistry().Get(n); v != nil {
			if r.active[n] != s.Key() {
				return "", wire.ErrConflict
			}
			owner, ok := v.(liveService)
			if !ok {
				return "", wire.ErrReconcile
			}
			owner.Connections().CloseActiveTCP()
			if tail := owner.TrafficTail(); tail != nil {
				tails = append(tails, tail)
			}
		}
		list = append(list, n)
	}
	op := "pause"
	if remove {
		op = "delete"
	}
	if len(list) > 0 {
		// A storage fault must not roll a restriction back to a live listener.
		if e := servicestate.Change(op, nil, list, false); e != nil {
			return "", e
		}
		for _, n := range list {
			if registry.ServiceRegistry().Get(n) != nil {
				return "", wire.ErrReconcile
			}
			delete(r.active, n)
			registry.ForgetForward(n)
		}
	}
	r.peers.Delete(s.Key())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, t := range tails {
		if p.Command.Scope.Object.Role != "entry" && len(p.Command.Meters) == 0 {
			if e := t.WaitClosed(ctx); e != nil {
				return "", e
			}
			continue
		}
		if e := t.Flush(ctx); e != nil {
			return "", e
		}
	}
	for _, m := range p.Command.Meters {
		if v, ok := r.collector.Book.State(m.Stream); ok && v.Running {
			return "", service.ErrTailUnconfirmed
		}
		r.collector.Disarm(m)
	}
	if len(list) > 0 {
		if e := servicestate.WithConfigLock(saveConfig); e != nil {
			return "", e
		}
	}
	return wire.Fingerprint("closed", s), nil
}

func (r *runtimeEngine) Execute(x wire.ResourceCommand, p authority.Prepared) (wire.ResourceProof, error) {
	if x.Scope.Object.Engine == "nftables" {
		return nftforward.DefaultCoordinator().ControlPair(x, p.Command)
	}
	var res wire.ResourceProof
	r.mu.Lock()
	defer r.mu.Unlock()
	s := x.Scope
	switch x.Step.Action {
	case "retire", "hold":
		retiring := x.Step.Action == "retire"
		if len(x.Gaps) > 0 {
			for _, n := range p.Command.Bundle.Names() {
				if r.active[n] != "" || registry.ServiceRegistry().Get(n) != nil {
					return res, wire.ErrConflict
				}
			}
			for _, g := range x.Gaps {
				v, ok := r.collector.Book.State(g.Stream)
				if !ok || v.Gap == nil || v.Running || v.Ended || !slices.Contains(p.Command.Meters, v.Meter) {
					return res, wire.ErrConflict
				}
				evidence := *v.Gap
				evidence.Permanent = true
				if evidence.Reason == "" {
					evidence.Reason = g.Reason
				}
				if evidence != g {
					return res, wire.ErrReconcile
				}
				if !v.Gap.Permanent {
					if _, err := r.collector.Book.Missing(g.Stream, g.Missing, g.Available, g.Reason, true); err != nil {
						return res, err
					}
				}
			}
		}
		proof, e := r.stop(s, p, retiring)
		if e != nil {
			return res, e
		}
		if retiring {
			for _, m := range p.Command.Meters {
				if _, ok := r.collector.Book.State(m.Stream); !ok {
					if x.Origin == nil {
						return res, wire.ErrReconcile
					}
					origin := x.Origin
					term := meter.Terms{User: origin.User, Grant: origin.Grant, Price: origin.Price, PolicyEpoch: s.PolicyEpoch, Restricted: !m.StatsOnly}
					if e := r.collector.Book.Register(m, term, m.Origin, origin.At); e != nil {
						return res, e
					}
				}
				if v, ok := r.collector.Book.State(m.Stream); ok {
					if v.Gap != nil {
						if !v.Gap.Permanent || !slices.Contains(x.Gaps, *v.Gap) {
							return res, wire.ErrReconcile
						}
						res.Released = append(res.Released, wire.PhysicalRelease{Stream: m.Stream, BindingID: m.BindingID, ResourceID: s.Object.ResourceID, Generation: s.Object.Generation, StepID: x.Step.CommandID, At: r.manager.Clock(), Preserved: true, Revoked: p.Hold == "retiring", Stopped: !v.Running, Drained: true, KernelClear: true, Exclusive: true})
						continue
					}
					if v.Ended {
						continue
					}
					if e = r.collector.Retire(m, x.Step.CommandID, proof, 0); e != nil {
						return res, e
					}
				}
			}
			if e = r.removeUnused(*p.Command.Bundle); e != nil {
				return res, e
			}
		}
	case "inspect", "drain":
		if x.Step.Action == "inspect" && x.Step.StepID == wire.ReadReset {
			if p.Retired || len(p.Command.Meters) == 0 {
				return res, wire.ErrReconcile
			}
			res.Positions = r.collector.ClearPoints(p.Command.Meters)
			return res, nil
		}
		drain := x.Step.Action == "drain"
		for _, n := range p.Command.Bundle.Names() {
			if r.active[n] != s.Key() {
				if drain {
					return res, wire.ErrConflict
				}
				continue
			}
			srv, ok := registry.ServiceRegistry().Get(n).(liveService)
			if !ok {
				return res, wire.ErrReconcile
			}
			if drain {
				res.Active += int64(srv.Connections().DrainNew())
			} else {
				res.Active += int64(srv.Connections().ActiveCount())
			}
		}
		if drain {
			for _, m := range p.Command.Meters {
				d, e := r.collector.Drain(m.Stream, x.Step.CommandID)
				if e != nil {
					return res, e
				}
				res.Drains = append(res.Drains, d)
			}
		}
	case "limiter":
		if e := r.bindLimit(x, p); e != nil {
			return res, e
		}
		res.Reference = x.Reference
	case "price":
		for _, ch := range x.Prices {
			if !slices.ContainsFunc(p.Command.Meters, func(m wire.Meter) bool { return m.Stream == ch.Stream && m.BindingID == ch.BindingID }) {
				return res, wire.ErrConflict
			}
			v, e := r.collector.Reprice(ch)
			if e != nil {
				return res, e
			}
			res.Prices = append(res.Prices, v)
		}
	default:
		return res, wire.ErrInvalid
	}
	return res, nil
}

func (r *runtimeEngine) removeUnused(b wire.Bundle) error {
	var all []error
	for _, chain := range b.Chains {
		used := false
		for _, v := range config.Global().Services {
			if v.Handler != nil && v.Handler.Chain == chain.Name {
				used = true
			}
		}
		if !used && registry.ChainRegistry().IsRegistered(chain.Name) {
			all = append(all, persistAuxiliary("DeleteChains", func() error { return deleteChain(deleteChainRequest{Chain: chain.Name}) }))
		}
	}
	for _, auth := range b.Authers {
		used := false
		for _, v := range config.Global().Services {
			if v.Handler != nil && v.Handler.Auther == auth.Name {
				used = true
			}
		}
		if !used && registry.AutherRegistry().IsRegistered(auth.Name) {
			all = append(all, persistAuxiliary("DeleteAuthers", func() error { return deleteAuther(deleteAutherRequest{Auther: auth.Name}) }))
		}
	}
	return errors.Join(all...)
}

func (r *runtimeEngine) KernelEvidence(s wire.Scope) (*wire.KernelRead, error) {
	p, ok := r.manager.Prepared(s)
	if !ok || p.Retired || p.Command.Bundle.Kernel == nil {
		return nil, wire.ErrReconcile
	}
	return nftforward.DefaultCoordinator().InspectPair(s, *p.Command.Bundle.Kernel, r.manager.Clock())
}

func (r *runtimeEngine) CheckRoute(x wire.ResourceCommand, prior wire.Authority) error {
	if x.Route == nil {
		return wire.ErrConflict
	}
	if x.Route.Restore {
		if x.Bundle.Kernel != nil {
			return nftforward.DefaultCoordinator().CheckRoute(x.Scope, *x.Bundle.Kernel, *x.Route)
		}
		return r.Check(x)
	}
	if x.Route.From != prior.Scope {
		return wire.ErrConflict
	}
	active, _ := r.Inspect(prior)
	if !active {
		return wire.ErrReconcile
	}
	p, ok := r.manager.Prepared(prior.Scope)
	if !ok || !slices.Equal(p.Command.Bundle.Names(), x.Bundle.Names()) {
		return wire.ErrConflict
	}
	if x.Bundle.Kernel != nil {
		return nftforward.DefaultCoordinator().CheckRoute(x.Scope, *x.Bundle.Kernel, *x.Route)
	}
	return r.Check(x)
}
