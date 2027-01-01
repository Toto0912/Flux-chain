package httpapi

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// Publication and history verification must reconstruct the very same
// physical streams, including unbilled UDP/TCP members of a chain.
func ingressMeter(j *engine.Job, site wire.Site, it nft.PlanItem, binding Row) wire.Meter {
	stream := wire.StreamKey{Site: site, StreamID: wire.Fingerprint("nft-meter", []any{it.ResourceID, j.Binding}), MeterEpoch: it.MeterEpoch}
	return wire.Meter{Owner: ownerOf(j), Stream: stream, Generation: j.Rev, Engine: "nftables", ServiceName: it.ServiceName, ResourceID: it.ResourceID,
		UserID: binding.I("user_id"), GrantID: binding.I("user_tunnel_id"), TunnelID: binding.I("tunnel_id"), StatsOnly: j.Chain(), BindingID: it.BindingID, MeterBasis: "nft_ip_bytes", OriginRef: j.Op}
}

func nftObject(j *engine.Job, site wire.Site, it nft.PlanItem, kernel wire.KernelPair) wire.Object {
	obj := wire.Object{Engine: "nftables", Site: site, Generation: j.Rev, ResourceID: it.ResourceID, Role: it.Role, Protocol: "tcp+udp", Port: it.Listen.Port, Address: it.Listen.IP}
	if obj.Address == "" {
		obj.Address = "0.0.0.0"
		if it.Family == 6 {
			obj.Address = "::"
		}
	}

	obj.Token = kernel.Token()
	return obj
}

func nftPairs(items []nft.PlanItem) (map[int][2]nft.PlanItem, error) {
	pairs := map[int][2]nft.PlanItem{}
	for _, it := range items {
		pair := pairs[it.Listen.Port]
		if it.Transport == "tcp" {
			pair[0] = it
		} else if it.Transport == "udp" {
			pair[1] = it
		} else {
			return nil, engine.ErrEvidence
		}
		pairs[it.Listen.Port] = pair
	}

	return pairs, nil
}

// Kernel preparation allocates both tokens in a fenced state. Bind the
// receipt to the same two protocol members before any meter or permit exists.
func (a *App) nftMembers(ctx context.Context, j *engine.Job) (*publication, error) {
	p := &publication{Revision: j.Rev, Op: j.Op, Before: j.PreviousEpoch}
	b, err := store.One(ctx, a.DB, "SELECT * FROM engine_usage_binding WHERE binding_id=? AND owner_kind=? AND owner_id=? AND node_id=? AND source_version='2.0.0' AND settlement_status='ACTIVE'", j.Binding, j.Owner.Kind, j.Owner.ID, j.Entry)
	if err != nil {
		return nil, err
	}
	rate := wire.Price{Ratio: "1", FlowMode: 1, PricingRev: 1}
	if !j.Chain() {
		tun, e := store.One(ctx, a.DB, "SELECT * FROM tunnel WHERE id=?", b.I("tunnel_id"))
		if e != nil {
			return nil, e
		}
		rate = startingPrice(tun)
	}
	rows, err := store.Rows(ctx, a.DB, "SELECT * FROM engine_resource WHERE op_id=? AND generation=? AND policy_epoch=?", j.Op, j.Rev, j.Epoch)
	if err != nil {
		return nil, err
	}
	indices := map[string]Row{}
	for _, r := range rows {
		indices[r.S("resource_id")] = r
	}
	for _, node := range j.Order {
		site, _, ok := a.permissions.Connected(node)
		if !ok || !site.Valid() || site.InstanceID != j.Origins[node].InstanceID {
			return nil, engine.ErrIdentity
		}
		items := a.materialize(j.Items[node])
		pairs, e := nftPairs(items)
		if e != nil {
			return nil, e
		}
		for _, it := range items {
			if it.Transport != "tcp" {
				continue
			}
			pair := pairs[it.Listen.Port]
			kernel := wire.KernelPair{Digest: wire.KernelDigest(pair[:])}
			t := permission.Target{UserID: b.I("user_id"), GrantID: b.I("user_tunnel_id"), TunnelID: b.I("tunnel_id"), Price: rate, Mode: wire.Autonomous, ModeEpoch: 1, Purpose: "current", OpID: j.Op}
			for k, v := range pair {
				id := v.ResourceID
				r := indices[id]
				if r.I("node_id") != node || r.I("token") < 1 || r.I("token") > 65535 || r.S("protocol") != v.Transport || v.Role != it.Role || r.I("port") != int64(it.Listen.Port) || r.S("binding_id") != v.BindingID {
					return nil, engine.ErrEvidence
				}
				delete(indices, id)
				kernel.Items[k] = wire.KernelRef{ResourceID: id, Token: uint16(r.I("token"))}
				if node == j.Entry {
					if v.BindingID != j.Binding || v.MeterEpoch != j.Meter {
						return nil, engine.ErrEvidence
					}
					t.Meters = append(t.Meters, ingressMeter(j, site, v, b))
				}
			}
			obj := nftObject(j, site, it, kernel)
			bundle := wire.Bundle{Kernel: &kernel}
			t.Scope = wire.Scope{Owner: ownerOf(j), Object: obj, ConfigDigest: bundle.Digest(), PolicyEpoch: j.Epoch, PathRev: j.Rev}
			p.Members = append(p.Members, member{Target: t, Config: bundle})
		}
	}
	if len(indices) != 0 || len(p.Members) == 0 {
		return nil, engine.ErrEvidence
	}
	if j.Chain() {
		l, e := loadLayout(ctx, a.DB, j.Next)
		if e != nil {
			return nil, e
		}
		pin := selectedTarget(l)
		first := l.Paths[l.Selected()].Hops[0]
		for _, v := range j.Items[j.Entry] {
			if v.Next == nil || v.Next.Port != l.TargetPort(first, pin) || v.Next.IP != route.HostKey(first.Host) {
				return nil, engine.ErrEvidence
			}
		}
		for _, ep := range l.Endpoints {
			if len(j.Items[ep.ID]) == 0 {
				return nil, engine.ErrEvidence
			}
			if err = a.addEcho(l, p, j.Epoch, ep, j.Items[ep.ID][0].Listen.IP, rate); err != nil {
				return nil, err
			}
		}
		if err = p.chainLink(l, l.Selected(), pin, j.Rev); err != nil {
			return nil, err
		}
	} else if e := p.link(); e != nil {
		return nil, e
	}
	old, e := permission.Targets(ctx, a.DB, ownerOf(j))
	if e != nil {
		return nil, e
	}
	for i := range p.Members {
		t := &p.Members[i].Target
		for _, v := range old {
			if v.OpID != j.Op || v.Purpose != "candidate" || v.Scope != t.Scope {
				continue
			}
			*t = v
			p.ActivationUntil = v.ActivationUntil
		}
	}
	for _, v := range old {
		if v.Purpose == "current" || v.Purpose == "held" && v.ClosingOp == j.Op {
			p.Previous = append(p.Previous, v)
		}
	}
	if e = a.bindKernel(ctx, j, p); e != nil {
		return nil, e
	}
	return p, nil
}

func (a *App) nftTrial(ctx context.Context, j *engine.Job) (*publication, error) {
	p, e := a.nftMembers(ctx, j)
	if e != nil {
		return nil, fmt.Errorf("kernel members: %w", e)
	}
	if p.ActivationUntil == 0 {
		if e = p.prepare(ctx, a); e != nil {
			return nil, e
		}
		if e = a.closeKernelIngress(ctx, j, p); e != nil {
			return nil, fmt.Errorf("kernel handover: %w", e)
		}
		if j.Paused {
			return p, nil
		}
		if e = a.DB.Tx(ctx, func(tx *sql.Tx) error {
			o, at := ownerOf(j), millis()
			if _, _, err := a.checkJob(ctx, tx, j); err != nil {
				return err
			}
			if _, err := store.One(ctx, tx, "SELECT id FROM "+j.Table()+" WHERE id=? AND policy_epoch=? AND desired_rev=? FOR UPDATE", o.OwnerID, j.Epoch, j.Rev); err != nil {
				return err
			}
			if err := store.RequireOne(ctx, tx, `UPDATE rule_intent SET policy_epoch=?,intent='enabled',reason='publish',updated_at=? WHERE owner_kind=? AND owner_id=? AND policy_epoch<? AND intent NOT IN ('deleted','revoked')`, j.Epoch, at, o.OwnerKind, o.OwnerID, j.Epoch); err != nil {
				return err
			}
			if j.Chain() {
				if err := store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=-3 WHERE id=? AND policy_epoch=?", o.OwnerID, j.Epoch); err != nil {
					return err
				}
			}
			return p.decide(ctx, tx, at)
		}); e != nil {
			return nil, fmt.Errorf("kernel trial: %w", e)
		}
	}
	if e = a.permissions.Await(ctx, p.targets(), false); e != nil {
		return nil, fmt.Errorf("kernel activation: %w", e)
	}
	return p, nil
}

// closeKernelIngress fences the previous admission point only after every
// preparation has succeeded. A failed prepare leaves the active path intact.
func (a *App) closeKernelIngress(ctx context.Context, j *engine.Job, p *publication) error {
	if len(p.Previous) == 0 {
		return nil
	}
	err := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if _, _, e := a.checkJob(ctx, tx, j); e != nil {
			return e
		}
		r, e := store.One(ctx, tx, "SELECT * FROM "+j.Table()+" WHERE id=? AND policy_epoch=? AND desired_rev=? FOR UPDATE", j.Owner.ID, j.Epoch, j.Rev)
		if e != nil {
			return e
		}
		at := millis()
		p.Transition = "held"
		if first := p.Previous[0]; first.Purpose == "held" {
			for _, t := range p.Previous {
				if t.Purpose != "held" || t.ClosingOp != j.Op || t.DrainUntil != first.DrainUntil {
					return store.ErrConflict
				}
			}
			if first.DrainUntil > 0 {
				p.Transition = "drain"
				p.DrainUntil = first.DrainUntil
			}
			return nil
		}
		if !j.Chain() && j.Mode == "edit" && r.I("tunnel_id") != j.Next.I("tunnel_id") {
			op, e := store.One(ctx, tx, "SELECT switch_config FROM forward_operation WHERE forward_id=? AND engine_op_id=? AND operation_type='deploy' FOR UPDATE", j.Owner.ID, j.Op)
			if e != nil {
				return e
			}
			var d forwardDraft
			if wire.Decode([]byte(op.S("switch_config")), &d) != nil || d.Impact == nil {
				return store.ErrConflict
			}
			r["desired_rev"], r["policy_epoch"], r["status"] = j.Previous, j.PreviousEpoch, j.PreviousStatus
			old, e := loadSpec(ctx, tx, r, nil, true)
			if e != nil {
				return e
			}
			next, e := loadSpec(ctx, tx, j.Next, old.Owner, true)
			if e != nil {
				return e
			}
			v, e := a.handoff(ctx, tx, old, next, at)
			if e != nil {
				return e
			}
			if e = verifyImpact(deployment{Impact: d.Impact}, v); e != nil {
				return e
			}
			if d.Impact.Choice == "drain" {
				p.Transition = "drain"
				if e = p.pinDrain(ctx, tx, at); e != nil {
					return e
				}
			}
		}
		return permission.Hold(ctx, tx, p.Previous, j.Op, at)
	})
	if err != nil {
		return err
	}
	if p.Transition == "drain" {
		return a.startDrain(ctx, p)
	}
	return a.holdPrevious(ctx, p)
}

// A paused edit still owns real, fenced kernel objects. Record the original
// zero meter positions so a subsequent delete can prove their finality.
// No activation decision is issued for these objects.
func (a *App) commitPausedKernel(ctx context.Context, tx *sql.Tx, j *engine.Job, p *publication, at int64) error {
	o := ownerOf(j)
	if e := store.RequireOne(ctx, tx, `UPDATE rule_intent SET policy_epoch=?,intent=IF(intent='disabled','disabled','paused'),updated_at=? WHERE owner_kind=? AND owner_id=? AND policy_epoch<? AND intent NOT IN ('deleted','revoked')`, j.Epoch, at, o.OwnerKind, o.OwnerID, j.Epoch); e != nil {
		return e
	}
	mode, epoch, e := permission.PublicationMode(ctx, tx, o, a.publicationMode())
	if e != nil {
		return e
	}
	ts := p.targets()
	for i := range ts {
		t := &ts[i]
		t.Mode, t.ModeEpoch = mode, epoch
		if e = registerMeters(ctx, tx, t, at); e != nil {
			return e
		}
	}
	if e = permission.Publish(ctx, tx, ts, "paused", at); e != nil {
		return e
	}
	return billing.QueueOwner(ctx, tx, o.OwnerKind, o.OwnerID, "paused", true, at)
}
