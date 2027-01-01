package httpapi

import (
	"context"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Bind the impact to effective business values. Time of observation and a
// routine refresh of the same authorization must not invalidate the preview.
func handoffVersion(s forwardSpec, engine string) decision.Versions {
	f, t, g := s.Rule, s.Tunnel, s.Grant
	return decision.Versions{Config: wire.Fingerprint("forward-edit", forwardFields(f)), Engine: engine,
		Binding:  wire.Fingerprint("rate-owner", []any{t.I("id"), g.I("id"), t.I("flow"), t.S("traffic_ratio"), g.I("speed_id")}),
		Endpoint: wire.Fingerprint("endpoints", []any{s.end(), f.I("in_port"), f.I("out_port"), t.S("tcp_listen_addr"), t.S("udp_listen_addr"), t.S("protocol"), t.S("interface_name")})}
}
func distinctEndpoints(a, b forwardSpec) bool {
	for _, x := range [][2]int64{{a.end().Entry, a.Rule.I("in_port")}, {a.end().Exit, a.Rule.I("out_port")}} {
		if x[0] == 0 {
			continue
		}
		if x[0] == b.end().Entry && x[1] == b.Rule.I("in_port") || x[0] == b.end().Exit && x[1] == b.Rule.I("out_port") {
			return false
		}
	}
	return true
}
func (a *App) handoff(ctx context.Context, q store.Queryer, old, next forwardSpec, at int64) (decision.HandoffFacts, error) {
	f := old.Rule
	v := decision.HandoffFacts{Rule: f.I("id"), Revision: f.I("desired_rev"), PolicyEpoch: f.I("policy_epoch"),
		Before: handoffVersion(old, f.S("effective_engine")), After: handoffVersion(next, next.Rule.S("forward_engine")),
		FromTunnel: old.Tunnel.I("id"), ToTunnel: next.Tunnel.I("id"), FromGrant: old.Grant.I("id"), ToGrant: next.Grant.I("id"),
		FromRatio: old.Tunnel.S("traffic_ratio"), ToRatio: next.Tunnel.S("traffic_ratio"), Permitted: allowed(old, at) && allowed(next, at), Live: f.I("status") != 0}
	if !v.Permitted {
		return v, reject("原隧道或目标隧道的授权已失效，请先核实权限")
	}
	rows, e := store.Rows(ctx, q, `SELECT * FROM resource_authority WHERE owner_kind='forward' AND owner_id=? AND purpose='current' ORDER BY scope_key`, v.Rule)
	if e != nil {
		return v, e
	}
	var scopes []wire.Scope
	var meters []wire.Meter
	isolated := len(rows) > 0
	for _, r := range rows {
		t, e := permission.Decode(r)
		if e != nil {
			return v, e
		}
		s := t.Scope
		i, ok := a.info(s.Object.Site.NodeID)
		if !ok || !i.Active || i.Instance != s.Object.Site.InstanceID || r.I("applied_until") <= at || r.I("blocked_at") > 0 || s.PolicyEpoch != v.PolicyEpoch || t.GrantID != v.FromGrant || t.TunnelID != v.FromTunnel || s.Object.Engine != v.Before.Engine {
			isolated = false
		}
		scopes = append(scopes, s)
		for _, m := range t.Meters {
			if !m.Valid() || m.Owner != s.Owner || m.TunnelID != v.FromTunnel || m.GrantID != v.FromGrant || m.Stream.Site != s.Object.Site {
				isolated = false
			}
			meters = append(meters, m)
		}
	}
	v.Evidence = wire.Fingerprint("current-deployment", []any{scopes, meters})
	v.IndependentListeners = distinctEndpoints(old, next)
	v.IndependentCounters = isolated && len(meters) > 0 && (old.name() != next.name() || v.Before.Engine == "nftables" && v.After.Engine == "nftables")
	v.CanRejectNew = isolated && v.Before.Engine == v.After.Engine && (v.Before.Engine == "gost" || v.Before.Engine == "nftables")
	v.CanTerminate = v.CanRejectNew
	return v, nil
}

type forwardPreview struct {
	*decision.Handoff
	Impact editImpact `json:"impact"`
}

func (c *Call) previewForward(old, target Row) (forwardPreview, error) {
	if old == nil {
		return forwardPreview{}, reject("请选择转发规则")
	}
	before, e := loadSpec(c.Ctx, c.DB, old, nil, false)
	if e != nil {
		return forwardPreview{}, e
	}
	next, e := loadSpec(c.Ctx, c.DB, target, before.Owner, false)
	if e != nil {
		return forwardPreview{}, e
	}
	if e = c.preconditions(c.Ctx, c.DB, next, old, "edit"); e != nil {
		return forwardPreview{}, e
	}
	if e = next.allocate(c.Ctx, c.DB, old); e != nil {
		return forwardPreview{}, e
	}
	if target.S("forward_engine") == "nftables" {
		p := c.forwardCheck(next)
		if e = p.err(); e != nil {
			return forwardPreview{}, e
		}
		normalizeFamily(target, p)
	}
	var handoff *decision.Handoff
	if old.I("tunnel_id") != target.I("tunnel_id") {
		v, err := c.handoff(c.Ctx, c.DB, before, next, millis())
		if err != nil {
			return forwardPreview{}, err
		}
		p, err := decision.Review(v)
		if err != nil {
			return forwardPreview{}, err
		}
		handoff = &p
	}
	impact, err := c.forwardReview(c.DB, before, next, handoff)
	if err != nil {
		return forwardPreview{}, err
	}
	return forwardPreview{handoff, impact}, nil
}

func (c *Call) confirmHandoff(q store.Queryer, old, next forwardSpec) (*decision.Handoff, error) {
	if old.Tunnel.I("id") == next.Tunnel.I("id") {
		review, e := c.forwardReview(q, old, next, nil)
		if e != nil {
			return nil, e
		}
		return nil, c.recheck(review)
	}
	v, e := c.handoff(c.Ctx, q, old, next, millis())
	if e != nil {
		return nil, e
	}
	p, e := decision.Recheck(v, c.Body.S("handoffStamp"))
	if errors.Is(e, wire.ErrConflict) {
		return &p, store.ErrConflict
	}
	if e == nil {
		review, err := c.forwardReview(q, old, next, &p)
		if err != nil {
			return nil, err
		}
		e = c.recheck(review)
	}
	return &p, e
}
func changedImpact(p *decision.Handoff) Result {
	return Reply(409, "交接条件已变化，请核对最新影响后再保存", p)
}
