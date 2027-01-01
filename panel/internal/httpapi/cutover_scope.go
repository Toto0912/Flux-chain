package httpapi

import (
	"context"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Node readiness alone is not authorization. During takeover only publish
// inside a surveyed, admitted group. An existing decision freezes the
// membership. Recovery, inventory and revocation keep their separate paths.
func (a *App) checkTakeoverCommand(ctx context.Context, x wire.SyncAuthority) error {
	if a.Config.Maintenance || a.Control == nil {
		return cutover.ErrScope
	}
	r := a.Control.Snapshot()
	if r.Phase == cutover.Active {
		return nil
	}
	pin, ok := r.Nodes[x.Site.NodeID]
	if !ok || r.Phase != cutover.Taking || !pin.Admitted || pin.Instance == "" || pin.Instance != x.Site.InstanceID || r.Installation != x.Site.InstallationID {
		return cutover.ErrScope
	}
	checked := map[string]bool{}
	allowed := func(s wire.Scope, opening bool) bool {
		k := groupKey(s.Owner.OwnerKind, s.Owner.OwnerID)
		g, ok := r.Groups[k]
		if !ok || s.Object.Site != x.Site || !slices.Contains(g.Nodes, x.Site.NodeID) {
			return false
		}
		if !opening {
			return true
		}
		if r.Suspended(k) || !g.Enabled || (g.Step != "publishing" && g.Step != "verified") || (g.Engine != s.Object.Engine && s.Object.Role != "probe") {
			return false
		}
		for _, id := range g.Nodes {
			p, ok := r.Nodes[id]
			if !ok || !p.Admitted || p.Instance == "" {
				return false
			}
		}
		if !checked[k] {
			config, e := a.currentConfiguration(ctx, g)
			if e != nil || config == "" || config != g.Configuration {
				return false
			}
			checked[k] = true
		}
		if r.Decision != nil {
			approved, ok := r.Decision.Approved[k]
			if !ok || !approved.Enabled || approved.Configuration != g.Configuration || approved.Engine != g.Engine || !slices.Equal(approved.Members, g.Nodes) {
				return false
			}
			if _, stopped := r.Narrow[k]; stopped {
				return false
			}
		}
		return true
	}
	if op := x.Operation; op != nil {
		switch op.Step.Action {
		case "inspect", "hold", "retire", "cancel":
			if !allowed(op.Scope, false) {
				return cutover.ErrScope
			}
		case "prepare", "limiter":
			if r.Decision != nil && op.Step.Action == "prepare" || !allowed(op.Scope, true) {
				return cutover.ErrScope
			}
		default:
			return cutover.ErrScope
		}
	}
	for _, v := range x.Items {
		if !allowed(v.Scope, true) || (v.Permit.Mode != wire.Online && (v.Permit.Mode != wire.Candidate || r.Decision != nil)) {
			return cutover.ErrScope
		}
	}
	return nil
}
