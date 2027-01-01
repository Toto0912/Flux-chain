package httpapi

import (
	"context"
	"database/sql"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The same declaration covers prepare, trial and commit. Children are
// explicit. No receiver has to reconstruct a root by parsing an operation ID.
func deploymentPlan(p *publication, purpose string, o wire.Owner, kernel bool) control.Plan {
	plan := control.Plan{ID: p.Op, Owner: o, Purpose: purpose, Digest: wire.Fingerprint("deployment", p)}
	for _, m := range p.Members {
		t := m.Target
		actions := []string{wire.Candidate, wire.Autonomous, wire.Online}
		if !p.Reuse {
			actions = append(actions, "prepare", "cancel")
		}
		main := control.Allow(t.Scope, t.OpID, actions...)
		main.Provisional = kernel
		plan.Members = append(plan.Members, main)
		if !p.Reuse {
			end := control.Allow(t.Scope, "expired-"+p.Op, "retire")
			end.Provisional = kernel
			plan.Members = append(plan.Members, end)
		}
	}
	if !p.Reuse {
		for _, t := range p.Previous {
			plan.Members = append(plan.Members, control.Allow(t.Scope, control.CloseID(t.Scope, p.Op), "hold", "release", "retire"))
			if o.OwnerKind == "forward" && purpose == "edit" {
				plan.Members = append(plan.Members, control.Allow(t.Scope, "drain-"+p.Op, "drain", "retire"))
			}
			if kernel || p.Switch != "" {
				restore := control.ReopenID(t.Scope, p.Op)
				if kernel {
					restore = control.RestoreID(t.Scope, p.Op)
				}
				plan.Members = append(plan.Members, control.Allow(t.Scope, restore, wire.Online, wire.Autonomous))
			}
		}
	}
	return plan
}
func (p *publication) declare(ctx context.Context, tx *sql.Tx, mode string, o wire.Owner) error {
	if p == nil {
		return nil
	}
	plan := deploymentPlan(p, mode, o, false)
	if len(plan.Members) == 0 && mode != "create" {
		return nil
	}
	_, e := control.BeginIntent(ctx, tx, plan, millis())
	return e
}
func (a *App) declareKernel(ctx context.Context, tx *sql.Tx, j *engine.Job, l *route.Layout) error {
	if !a.managed {
		return nil
	}
	o := ownerOf(j)
	p := &publication{Op: j.Op, Revision: j.Rev}
	prev, e := permission.Targets(ctx, tx, o)
	if e != nil {
		return e
	}
	for _, t := range prev {
		if t.Purpose == "current" {
			p.Previous = append(p.Previous, t)
		}
	}
	for _, n := range j.Order {
		site, _, ok := a.permissions.Connected(n)
		if !ok || !site.Valid() || site.InstanceID != j.Origins[n].InstanceID {
			return wire.ErrReconcile
		}
		for _, it := range j.Items[n] {
			if it.Transport != "tcp" {
				continue
			}
			obj := wire.Object{Engine: "nftables", Site: site, Generation: j.Rev, ResourceID: it.ResourceID, Role: it.Role, Protocol: "tcp+udp", Port: it.Listen.Port, Address: it.Listen.IP}
			if obj.Address == "" {
				obj.Address = "0.0.0.0"
				if it.Family == 6 {
					obj.Address = "::"
				}
			}
			s := wire.Scope{Owner: o, Object: obj, PolicyEpoch: j.Epoch, PathRev: j.Rev}
			p.Members = append(p.Members, member{Target: permission.Target{Scope: s, OpID: j.Op}})
		}
	}
	if l != nil {
		for _, ep := range l.Endpoints {
			if len(j.Items[ep.ID]) == 0 {
				return wire.ErrReconcile
			}
			if e = a.addEcho(*l, p, j.Epoch, ep, j.Items[ep.ID][0].Listen.IP, wire.Price{Ratio: "1", PricingRev: 1, FlowMode: 1}); e != nil {
				return e
			}
		}
	}
	plan := deploymentPlan(p, j.Mode, o, true)
	plan.Digest = wire.Fingerprint("kernel-decision", []any{j.Stamp, j.Owner, j.Order, j.Items, j.Origins})
	_, e = control.BeginIntent(ctx, tx, plan, millis())
	return e
}

func (a *App) bindKernel(ctx context.Context, j *engine.Job, p *publication) error {
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		r, e := control.Lookup(ctx, tx, j.Op)
		if e != nil {
			return e
		}
		for _, m := range p.Members {
			for _, op := range []string{j.Op, "expired-" + j.Op} {
				if e := control.BindToken(ctx, tx, m.Target.Scope, op, r); e != nil {
					return e
				}
			}
		}
		return nil
	})
}

func declarePath(ctx context.Context, tx *sql.Tx, d *pathChange, prior *pathChange) error {
	p := d.Plan
	var ref wire.Root
	var err error
	// A rollback is a child of the original proposal. If that rollback
	// itself expired, expirePath has locked the current journal, rechecked
	// eligibility and computed a strictly newer path. Only then may it
	// start an independent recovery decision. Never infer this from a
	// missing root or a failed lookup.
	if prior != nil {
		if prior.Plan.ActivationUntil <= 0 || prior.Plan.ActivationUntil > millis() || p.Op != wire.Fingerprint("rollback-route", prior.Plan.Op) {
			return wire.ErrConflict
		}
		for _, cmd := range prior.Commands {
			r, e := control.ResumeIntent(ctx, tx, cmd.Scope, prior.Plan.Op, "prepare")
			if e != nil || !cmd.Step.Bound() || r != cmd.Step.Root || cmd.Step.OpID != prior.Plan.Op {
				return wire.ErrReconcile
			}
		}
	}
	if prior == nil || prior.Commands[0].Route.Restore {
		plan := control.Plan{ID: p.Op, Owner: p.Members[0].Target.Scope.Owner, Purpose: "path", Digest: wire.Fingerprint("path-decision", []any{d.Choice, p.targets(), p.Previous})}
		undo := wire.Fingerprint("rollback-route", p.Op)
		for _, m := range p.Members {
			s := m.Target.Scope
			plan.Members = append(plan.Members, control.Allow(s, p.Op, "prepare", wire.Candidate, wire.Online, wire.Autonomous))
			s.PathRev++
			s.MemberDigest, s.ConfigDigest = "", ""
			back := control.Allow(s, undo, "prepare", wire.Candidate, wire.Online, wire.Autonomous)
			back.Provisional = true
			plan.Members = append(plan.Members, back)
		}
		for _, s := range d.Rollback {
			s.MemberDigest, s.ConfigDigest = "", ""
			back := control.Allow(s, undo, "prepare", wire.Candidate, wire.Online, wire.Autonomous)
			back.Provisional = true
			plan.Members = append(plan.Members, back)
		}
		ref, err = control.BeginIntent(ctx, tx, plan, millis())
	} else {
		ref, err = control.Lookup(ctx, tx, prior.Plan.Op)
		if err == nil {
			for _, m := range p.Members {
				if e := control.BindToken(ctx, tx, m.Target.Scope, p.Op, ref); e != nil {
					return e
				}
			}
		}
	}
	if err != nil {
		return err
	}
	for i := range d.Commands {
		cmd := &d.Commands[i]
		cmd.Step = cmd.Step.Bind(ref, cmd.Scope, cmd.Payload())
	}
	return nil
}
