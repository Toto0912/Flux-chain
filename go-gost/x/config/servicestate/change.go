package servicestate

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"

	"github.com/go-gost/x/config"
	parser "github.com/go-gost/x/config/parsing/service"
	"github.com/go-gost/x/registry"
	xservice "github.com/go-gost/x/service"
)

var serviceMu sync.Mutex
var probeName = regexp.MustCompile("^fcx_[1-9][0-9]*_([0-9]+|[0-9a-f]{64})_stun$")

// A managed UDP probe survives in gost.json while restart admission
// suspends it. A new generation must replace, not resume, its old
// destination metadata. Keep AddService conflicts for every other service.
func ownedProbe(s *config.ServiceConfig) bool {
	return s != nil && probeName.MatchString(s.Name) && s.Handler != nil && s.Handler.Type == "fluxchain-stun" &&
		s.Listener != nil && s.Listener.Type == "udp" && s.Forwarder == nil
}

func IsManaged(name string) bool { return config.IsManagedForward(name) }

// ValidateLimiter enforces the panel contract without changing generic GOST configurations.
func ValidateLimiter(cfg *config.ServiceConfig) error {
	return ValidateLimiterWith(cfg, registry.TrafficLimiterRegistry().IsRegistered)
}

// A full reload must validate against the proposed definitions, even while the
// previous limiter still serves active traffic.
func ValidateLimiterWith(cfg *config.ServiceConfig, exists func(string) bool) error {
	if cfg != nil && IsManaged(cfg.Name) && cfg.Limiter != "" && !exists(cfg.Limiter) {
		return fmt.Errorf("%w: %s", ErrLimiterMissing, cfg.Limiter)
	}
	return nil
}

func equalConfig(a, b *config.ServiceConfig) bool {
	// JSON also normalizes equivalent numeric metadata loaded back from disk.
	x, err := json.Marshal(a)
	if err != nil {
		return false
	}
	y, err := json.Marshal(b)
	return err == nil && bytes.Equal(x, y)
}

// Only panel-managed chain exits with one unqualified priority pin can change
// their active target in place. Compare everything else before skipping a rebind.
func withoutTargetPin(cfg *config.ServiceConfig) (*config.ServiceConfig, string) {
	if cfg == nil || !strings.HasPrefix(cfg.Name, "fcx_") || cfg.Forwarder == nil ||
		cfg.Forwarder.Name != "" || cfg.Forwarder.Hop != "" || cfg.Forwarder.TargetHealth != nil {
		return nil, ""
	}
	clone := config.CloneService(cfg)
	var addr string
	for _, node := range clone.Forwarder.Nodes {
		if node == nil || node.Addr == "" {
			return nil, ""
		}
		if node.Matcher == nil {
			continue
		}
		if addr != "" || node.Matcher.Rule != "" || node.Matcher.Priority != 1 {
			return nil, ""
		}
		addr = node.Addr
		node.Matcher = nil
	}
	return clone, addr
}

var (
	ErrLimiterMissing = errors.New("traffic limiter definition missing")
	ErrInvalid        = errors.New("invalid service")
	ErrExists         = errors.New("service already exists")
	ErrMissing        = errors.New("service not found")
)

type serviceChange struct {
	name      string
	old, next *config.ServiceConfig
	running   bool
}

// StartConfigured requires the configuration lock and a released listener.
func StartConfigured(c *config.ServiceConfig, active *xservice.TCPConnections) error {
	if c == nil || c.Metadata["paused"] == true {
		return nil
	}
	svc, err := parser.ParseService(config.CloneService(c))
	if err != nil {
		return err
	}
	if owner, ok := svc.(interface {
		UseConnections(*xservice.TCPConnections)
	}); ok && active != nil {
		owner.UseConnections(active)
	}
	if err = registry.ServiceRegistry().Register(c.Name, svc); err != nil {
		_ = xservice.DiscardPrepared(svc)
		return err
	}
	go svc.Serve()
	return nil
}

// WithConfigLock serializes persistent control-plane changes with listener updates.
func WithConfigLock(change func() error) error {
	serviceMu.Lock()
	defer serviceMu.Unlock()
	return change()
}

func Change(op string, configs []config.ServiceConfig, names []string, persist bool) error {
	serviceMu.Lock()
	defer serviceMu.Unlock()
	return changeLocked(op, configs, names, persist)
}

// DeleteForHandoff snapshots the same running listeners that changeLocked
// will remove. Callers must discard the snapshot on any persistence failure.
func DeleteForHandoff(names []string, capture func(string), keep func(string, *xservice.TrafficTail)) error {
	serviceMu.Lock()
	defer serviceMu.Unlock()
	tails := map[string]*xservice.TrafficTail{}
	for _, name := range names {
		if config.IsManagedForward(name) || config.IsChainIngress(name) {
			if svc, ok := registry.ServiceRegistry().Get(name).(interface{ TrafficTail() *xservice.TrafficTail }); ok {
				if tail := svc.TrafficTail(); tail != nil {
					tails[name] = tail
				}
			}
		}
	}
	for _, cfg := range config.Global().Services {
		if cfg == nil || !(config.IsManagedForward(cfg.Name) || config.IsChainIngress(cfg.Name)) ||
			!strings.HasSuffix(cfg.Name, "_udp") {
			continue
		}
		for _, name := range names {
			if name == cfg.Name && cfg.IsNativeUDPForward() {
				capture(name)
				break
			}
		}
	}
	if e := changeLocked("delete", nil, names, true); e != nil {
		return e
	}
	for name, tail := range tails {
		keep(name, tail)
	}
	return nil
}

func ConfirmPause(names []string) (map[string]string, error) {
	serviceMu.Lock()
	defer serviceMu.Unlock()
	states := make(map[string]string, len(names))
	var failures []error
	if len(names) == 0 {
		return states, ErrInvalid
	}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if name == "" || name != strings.TrimSpace(name) || seen[name] {
			return states, ErrInvalid
		}
		seen[name] = true
	}
	for _, name := range names {
		if err := changeLocked("pause", nil, []string{name}, true); err != nil {
			states[name] = "unconfirmed"
			failures = append(failures, err)
			continue
		}
		if registry.ServiceRegistry().Get(name) != nil {
			states[name] = "unconfirmed"
			failures = append(failures, errors.New("listener still registered"))
			continue
		}
		states[name] = "absent"
		for _, service := range config.Global().Services {
			if service != nil && service.Name == name {
				states[name] = "stopped"
				break
			}
		}
	}
	return states, errors.Join(failures...)
}

func changeLocked(op string, configs []config.ServiceConfig, names []string, persist bool) error {
	desired := make(map[string]*config.ServiceConfig)
	for i := range configs {
		configs[i].Name = strings.TrimSpace(configs[i].Name)
		names = append(names, configs[i].Name)
		desired[configs[i].Name] = &configs[i]
	}
	if len(names) == 0 {
		return fmt.Errorf("%w: empty list", ErrInvalid)
	}
	previous := make(map[string]*config.ServiceConfig)
	for _, c := range config.Global().Services {
		if c != nil {
			previous[c.Name] = c
		}
	}
	seen := make(map[string]bool)
	var changes []serviceChange
	for _, raw := range names {
		name := strings.TrimSpace(raw)
		if name == "" || seen[name] {
			return fmt.Errorf("%w: empty or duplicate name %q", ErrInvalid, name)
		}
		seen[name] = true
		old := previous[name]
		running := registry.ServiceRegistry().Get(name) != nil
		if IsManaged(name) && (op == "install" || op == "create" || op == "update" || op == "resume") {
			target := desired[name]
			if target == nil {
				target = old
			}
			if err := ValidateLimiter(target); err != nil {
				return err
			}
		}
		if op == "create" {
			if old != nil || running {
				if !ownedProbe(old) || !ownedProbe(desired[name]) {
					return fmt.Errorf("%w: %s", ErrExists, name)
				}
				if running && equalConfig(old, desired[name]) {
					continue
				}
			}
		} else if op == "install" {
			if desired[name] == nil {
				return ErrInvalid
			}
			if running && old != nil && equalConfig(old, desired[name]) {
				continue
			}
		} else if old == nil && (op == "pause" || op == "delete") {
			if running {
				changes = append(changes, serviceChange{name: name, running: true})
			}
			continue
		} else if old == nil {
			return fmt.Errorf("%w: %s", ErrMissing, name)
		}
		next := desired[name]
		switch op {
		case "update":
			if old.Metadata["paused"] == true {
				return fmt.Errorf("%w: %s is paused", ErrInvalid, name)
			}
			if (IsManaged(name) || config.IsChainIngress(name)) && running && equalConfig(old, next) {
				continue
			}
		case "pause", "resume":
			paused := op == "pause"
			if (old.Metadata["paused"] == true) == paused && running == !paused && (next == nil || next.Limiter == old.Limiter) {
				continue
			}
			clone := *old
			if next != nil && !paused {
				clone.Limiter = next.Limiter
			}
			clone.Metadata = make(map[string]any, len(old.Metadata)+1)
			for k, v := range old.Metadata {
				clone.Metadata[k] = v
			}
			if paused {
				clone.Metadata["paused"] = true
			} else {
				delete(clone.Metadata, "paused")
				if len(clone.Metadata) == 0 {
					clone.Metadata = nil
				}
			}
			next = &clone
		}
		changes = append(changes, serviceChange{name, old, next, running})
	}
	// One pool per logical service. Capture ownership before releasing the listener.
	connections := make(map[string]*xservice.TCPConnections)
	pool := func(name string) *xservice.TCPConnections {
		if owner, ok := registry.ServiceRegistry().Get(name).(interface {
			Connections() *xservice.TCPConnections
		}); ok {
			return owner.Connections()
		}
		return nil
	}
	previousPins := make(map[string]string)
	rollback := func(applied []serviceChange, cause error) error {
		for i := len(applied) - 1; i >= 0; i-- {
			c := applied[i]
			if addr, ok := previousPins[c.name]; ok {
				if setter, ok := registry.ServiceRegistry().Get(c.name).(interface{ SetPreferredTarget(string) bool }); ok && setter.SetPreferredTarget(addr) {
					continue
				}
			}
			registry.ServiceRegistry().Unregister(c.name)
			if c.running && c.old != nil {
				err := StartConfigured(c.old, connections[c.name])
				cause = errors.Join(cause, err)
				if err == nil && registry.ServiceRegistry().Get(c.name) != nil {
					continue
				}
			} else if c.running {
				cause = errors.Join(cause, fmt.Errorf("%s: orphan listener stopped, configuration missing", c.name))
			}
			if abandoned := connections[c.name]; abandoned != nil {
				abandoned.CloseActiveTCP()
			}
		}
		return cause
	}
	var paused []*xservice.TCPConnections
	for i, c := range changes {
		if c.running {
			if (op == "update" || op == "install") && c.old != nil && strings.HasPrefix(c.name, "fcx_") {
				a, oldAddr := withoutTargetPin(c.old)
				b, nextAddr := withoutTargetPin(c.next)
				if oldAddr != "" && nextAddr != "" && equalConfig(a, b) {
					if setter, ok := registry.ServiceRegistry().Get(c.name).(interface{ SetPreferredTarget(string) bool }); ok && setter.SetPreferredTarget(nextAddr) {
						previousPins[c.name] = oldAddr
						continue
					}
				}
			}
			connections[c.name] = pool(c.name)
			if c.next == nil || c.next.Metadata["paused"] == true {
				if old := connections[c.name]; old != nil {
					paused = append(paused, old)
				}
			}
			registry.ServiceRegistry().Unregister(c.name)
		}
		if err := StartConfigured(c.next, connections[c.name]); err != nil {
			return rollback(changes[:i+1], err)
		}
		if connections[c.name] == nil {
			connections[c.name] = pool(c.name)
		}
	}
	publish := func(reverse bool) {
		config.OnUpdate(func(global *config.Config) error {
			for _, change := range changes {
				val := config.CloneService(change.next)
				if reverse {
					val = config.CloneService(change.old)
				}
				found := false
				for i, c := range global.Services {
					if c != nil && c.Name == change.name {
						if val != nil {
							global.Services[i] = val
						} else {
							global.Services = append(global.Services[:i], global.Services[i+1:]...)
						}
						found = true
						break
					}
				}
				if !found && val != nil {
					global.Services = append(global.Services, val)
				}
			}
			return nil
		})
	}
	publish(false)
	if persist {
		if err := config.Save("gost.json", "json"); err != nil {
			publish(true)
			return rollback(changes, err)
		}
	}
	for _, owner := range paused {
		owner.CloseActiveTCP()
	}
	return nil
}

// Install only prepared services. The caller has already reconciled all
// referenced objects and armed the counters under the generation fence.
func Install(services []config.ServiceConfig, commit func() bool) error {
	return WithConfigLock(func() error {
		if !commit() {
			return ErrInvalid
		}
		return changeLocked("install", services, nil, true)
	})
}

func Matches(cfg *config.ServiceConfig) bool {
	if cfg == nil || registry.ServiceRegistry().Get(cfg.Name) == nil {
		return false
	}
	if config.IsManagedForward(cfg.Name) && !strings.HasSuffix(cfg.Name, "_tls") {
		if id, ok := registry.ForwardReference(cfg.Name); !ok || id != cfg.Limiter {
			return false
		}
	}
	v := config.ServiceSnapshot(cfg.Name)
	return v != nil && equalConfig(v, cfg)
}
