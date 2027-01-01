package loader

import (
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/go-gost/core/logger"
	"github.com/go-gost/core/service"
	"github.com/go-gost/x/config"
	parser "github.com/go-gost/x/config/parsing/service"
	"github.com/go-gost/x/config/servicestate"
	"github.com/go-gost/x/registry"
	xservice "github.com/go-gost/x/service"
)

// Service configuration, listener ownership and the TCP pool are different:
// a saved but paused service must not be started by rollback.
type listenerChange struct {
	reload   bool
	next     map[string]service.Service
	active   []*config.ServiceConfig
	released []*config.ServiceConfig
	pools    map[string]*xservice.TCPConnections
}

// Treat addresses on one port as potentially overlapping, including wildcard
// binds and listeners whose configured host resolved to a concrete address.
func bindGroup(addr string) string {
	if _, port, err := net.SplitHostPort(addr); err == nil && port != "0" {
		return ":" + port
	}
	return addr
}

// Only a TCP listener can conflict with another TCP bind, likewise UDP.
// Be conservative with other listener implementations and host names.
func overlaps(s *config.ServiceConfig, active net.Addr) bool {
	kind := "tcp"
	if s.Listener != nil && strings.TrimSpace(s.Listener.Type) != "" {
		kind = s.Listener.Type
	}
	if kind != "tcp" && kind != "udp" {
		return true
	}
	if (kind == "tcp" && active.Network() == "udp") || (kind == "udp" && active.Network() == "tcp") {
		return false
	}
	host, _, _ := net.SplitHostPort(s.Addr)
	oldHost, _, _ := net.SplitHostPort(active.String())
	ip, old := net.ParseIP(host), net.ParseIP(oldHost)
	return ip == nil || old == nil || ip.IsUnspecified() || old.IsUnspecified() || ip.Equal(old)
}

func (c *listenerChange) prepare(services []*config.ServiceConfig, hasLimiter func(string) bool) error {
	c.next = make(map[string]service.Service)
	c.pools = make(map[string]*xservice.TCPConnections)
	bound := make(map[string][]string)
	running := registry.ServiceRegistry().GetAll()
	for name, svc := range running {
		key := bindGroup(svc.Addr().String())
		bound[key] = append(bound[key], name)
		if owner, ok := svc.(interface {
			Connections() *xservice.TCPConnections
		}); ok {
			c.pools[name] = owner.Connections()
		}
	}
	seen := make(map[string]bool)
	handoff := make(map[string][]string)
	var rebind []*config.ServiceConfig
	for _, s := range services {
		if s == nil || strings.TrimSpace(s.Name) == "" {
			return servicestate.ErrInvalid
		}
		if seen[s.Name] {
			return fmt.Errorf("service %q: %w", s.Name, registry.ErrDup)
		}
		seen[s.Name] = true
		if s.Metadata["paused"] == true {
			continue
		}
		if err := servicestate.ValidateLimiterWith(s, hasLimiter); err != nil {
			// Only startup may isolate a broken stored rule. Skipping it on
			// reload would silently remove its current working listener.
			if c.reload {
				return fmt.Errorf("service %q: %w", s.Name, err)
			}
			logger.Default().Warnf("service %s skipped: %v", s.Name, err)
			continue
		}
		for _, name := range bound[bindGroup(s.Addr)] {
			if overlaps(s, running[name].Addr()) {
				handoff[s.Name] = append(handoff[s.Name], name)
			}
		}
		if len(handoff[s.Name]) > 0 {
			rebind = append(rebind, s)
		} else {
			c.active = append(c.active, s)
		}
	}
	// Acquire all independent listeners before releasing even one live socket.
	// A conflicting new port therefore cannot interrupt existing services.
	for _, s := range c.active {
		if err := c.open(s); err != nil {
			return err
		}
	}
	if len(rebind) > 0 {
		prior := make(map[string]*config.ServiceConfig)
		for _, s := range config.Global().Services {
			if s != nil {
				prior[s.Name] = s
			}
		}
		for _, s := range rebind {
			for _, name := range handoff[s.Name] {
				if running[name] == nil {
					continue
				}
				old := prior[name]
				if old == nil || old.Metadata["paused"] == true {
					return fmt.Errorf("service %q has no restorable active configuration", name)
				}
				c.released = append(c.released, old)
				registry.ServiceRegistry().Unregister(name)
				delete(running, name)
			}
			if err := c.open(s); err != nil {
				return err
			}
		}
		c.active = append(c.active, rebind...)
	}
	// A listener in the candidate set has not served any packets yet.
	for _, s := range c.active {
		if err := xservice.BindTraffic(c.next[s.Name]); err != nil {
			return fmt.Errorf("service %q: %w", s.Name, err)
		}
	}
	return nil
}

func (c *listenerChange) open(s *config.ServiceConfig) error {
	svc, err := parser.PrepareService(s)
	if err != nil {
		return fmt.Errorf("service %q: %w", s.Name, err)
	}
	if pool := c.pools[s.Name]; pool != nil {
		if owner, ok := svc.(interface {
			UseConnections(*xservice.TCPConnections)
		}); ok {
			owner.UseConnections(pool)
		}
	}
	c.next[s.Name] = svc
	return nil
}

func (c *listenerChange) commit() {
	for _, s := range c.active {
		parser.PublishLimiter(s)
	}
	registry.ReplaceServices(c.next)
}

func (c *listenerChange) discard() error {
	var result error
	for name, svc := range c.next {
		if err := xservice.DiscardPrepared(svc); err != nil {
			result = errors.Join(result, fmt.Errorf("discard listener %q: %w", name, err))
		}
	}
	return result
}

// Called only after discarding all candidate sockets and restoring the
// previous logger and TLS bindings. Continue restoring after any one failure.
func (c *listenerChange) restore() error {
	var result error
	for _, s := range c.released {
		if err := servicestate.StartConfigured(s, c.pools[s.Name]); err != nil {
			result = errors.Join(result, fmt.Errorf("原服务 %q 恢复失败: %w", s.Name, err))
		}
	}
	return result
}

// The stored configuration can include paused or quarantined rules. Check
// actual registration as well: a reload must still repair a missing service.
func canKeepListeners(cfg *config.Config) bool {
	if !onlyOutputChanges(cfg) {
		return false
	}
	live := registry.ServiceRegistry().GetAll()
	for _, s := range cfg.Services {
		if s == nil {
			return false
		}
		if s.Metadata["paused"] == true {
			continue
		}
		svc := live[s.Name]
		if svc == nil || servicestate.ValidateLimiter(s) != nil {
			return false
		}
		if v, ok := svc.(interface{ Status() *xservice.Status }); ok {
			switch v.Status().State() {
			case xservice.StateRunning, xservice.StateReady:
			default:
				return false
			}
		}
		if servicestate.IsManaged(s.Name) && !strings.HasSuffix(s.Name, "_tls") {
			if ref, ok := registry.ForwardReference(s.Name); !ok || ref != s.Limiter {
				return false
			}
		}
		delete(live, s.Name)
	}
	return len(live) == 0
}
