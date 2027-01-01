package socket

import (
	"slices"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/authority"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/servicestate"
	"github.com/go-gost/x/registry"
)

// The listener owns the meter. Update only the service's lookup key.
// The config, the speed definition and the live reference must all agree.
func (r *runtimeEngine) bindLimit(c wire.ResourceCommand, p authority.Prepared) error {
	ref := c.Reference
	if ref == nil || p.Command.Bundle == nil {
		return wire.ErrInvalid
	}
	return servicestate.WithConfigLock(func() error {
		if ref.Name != "" {
			if !registry.TrafficLimiterRegistry().IsRegistered(ref.Name) {
				return servicestate.ErrLimiterMissing
			}
			list := config.Global().Limiters
			if !slices.ContainsFunc(list, func(v *config.LimiterConfig) bool {
				return v != nil && v.Name == ref.Name && slices.Equal(v.Limits, ref.Limits)
			}) {
				return wire.ErrReconcile
			}
		}
		names := p.Command.Bundle.Names()
		for _, n := range names {
			if id := r.active[n]; id != "" && id != c.Scope.Key() {
				return wire.ErrConflict
			}
			if registry.ServiceRegistry().Get(n) != nil {
				if _, ok := registry.ForwardReference(n); !ok || r.active[n] != c.Scope.Key() {
					return wire.ErrReconcile
				}
			}
		}
		if e := config.OnUpdate(func(v *config.Config) error {
			for _, s := range v.Services {
				if s != nil && slices.Contains(names, s.Name) {
					s.Limiter = ref.Name
					if r.active[s.Name] == c.Scope.Key() {
						registry.ForwardLimit(s.Name, ref.Name)
					}
				}
			}
			return nil
		}); e != nil {
			return e
		}
		for _, n := range names {
			if r.active[n] == c.Scope.Key() {
				s := config.ServiceSnapshot(n)
				if id, ok := registry.ForwardReference(n); !ok || id != ref.Name || s == nil || s.Limiter != ref.Name {
					return wire.ErrReconcile
				}
			}
		}
		return saveConfig()
	})
}
