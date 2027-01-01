package session

import (
	"context"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
)

// OpenKeys publishes only checked scopes. Peers never share readiness, even
// when a reconnect uses the same persistent instance. Denials do not wait
// behind this handshake. Reserve a fresh revision also after a lost reply.
func (h *Hub) OpenKeys(ctx context.Context, node int64, sid, installation string, keys ...string) error {
	p := h.get(node)
	if p == nil || !p.info.Active || p.info.ID != sid || p.info.Instance == "" || installation == "" {
		return wire.ErrReconcile
	}
	p.opening.Lock()
	defer p.opening.Unlock()
	p.mu.Lock()
	if p.gate == nil || (p.gate.State != "RECONCILING" && p.gate.State != "READY") {
		p.mu.Unlock()
		return wire.ErrRestricted
	}
	g := *p.gate
	p.mu.Unlock()
	g.Ready = slices.Clone(g.Ready)
	// A verified instance without live rules may still need its last
	// collection receipt. READY with no keys cannot open a business scope.
	additions := len(keys) == 0 && g.State != "READY"
	for _, k := range keys {
		if k == "" {
			return wire.ErrInvalid
		}
		if !slices.Contains(g.Ready, k) {
			g.Ready = append(g.Ready, k)
			additions = true
		}
	}
	if !additions {
		return nil
	}
	p.sentRev = max(g.Revision, p.sentRev) + 1
	g.State, g.Revision = "READY", p.sentRev
	msg := wire.SyncAuthority{Gate: &g, Site: wire.Site{NodeID: node, InstanceID: p.info.Instance, InstallationID: installation}, Page: wire.Part{BatchID: wire.ID(), SyncRev: g.Revision, Part: 1, Parts: 1, Complete: true, Full: true}}
	return h.Call(ctx, node, sid, "SyncAuthority", msg, nil)
}
