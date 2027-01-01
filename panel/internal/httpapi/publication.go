package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

// publication is embedded in the existing operation record. Prepare,
// activation and final confirmation use the same ordered physical members.
type publication struct {
	CreateRequest   string              `json:"createRequest,omitempty"`
	Switch          string              `json:"switch,omitempty"`
	Op              string              `json:"op"`
	Revision        int64               `json:"revision"`
	Before          int64               `json:"before"`
	Members         []member            `json:"members"`
	Previous        []permission.Target `json:"previous,omitempty"`
	ActivationUntil int64               `json:"activationUntil,omitempty"`
	Reuse           bool                `json:"reuse,omitempty"`
	DrainUntil      int64               `json:"drainUntil,omitempty"`
	Transition      string              `json:"transition,omitempty"`
}
type member struct {
	Target permission.Target `json:"target"`
	Config wire.Bundle       `json:"config"`
}

func (p *publication) targets() []permission.Target {
	out := make([]permission.Target, 0, len(p.Members))
	for _, v := range p.Members {
		out = append(out, v.Target)
	}
	return out
}
func (p *publication) prepare(ctx context.Context, a *App) error {
	if p.Reuse {
		return nil
	}
	for _, m := range p.Members {
		c := wire.ResourceCommand{Scope: m.Target.Scope, Bundle: &m.Config, Meters: m.Target.Meters}
		c.Sign(p.Op, "prepare", "prepare")
		if receipt, e := a.permissions.Execute(ctx, &c); e != nil {
			if e == wire.ErrListen && c.Scope.Owner.OwnerKind == "forward" && receipt.RejectedListen(c.Scope, c.Step) {
				return rejectedListener(c, receipt)
			}
			return fmt.Errorf("prepare %d: %w", c.Scope.Object.Site.NodeID, e)
		}
	}
	return nil
}
func (p *publication) decide(ctx context.Context, tx *sql.Tx, at int64) error {
	if p.ActivationUntil > 0 || len(p.Members) == 0 {
		return wire.ErrConflict
	}
	o := p.Members[0].Target.Scope.Owner
	_, epoch, e := permission.PublicationMode(ctx, tx, o, wire.Autonomous)
	if e != nil {
		return e
	}
	end := at + 90000
	if o.OwnerKind == "chain" {
		end = at + 120000
	}
	for i := range p.Members {
		t := &p.Members[i].Target
		if e := permission.Check(ctx, tx, *t, at); e != nil {
			return e
		}
		if !p.Reuse {
			if e := registerMeters(ctx, tx, t, at); e != nil {
				return e
			}
		}
		// A resume reuses the physical identity, not the old permission.
		t.ModeEpoch = epoch
		t.Purpose = "candidate"
		t.Mode = wire.Candidate
		t.ActivationUntil = end
	}
	if p.Transition == "drain" {
		if e := permission.MarkDraining(ctx, tx, p.Previous, p.Op, p.DrainUntil); e != nil {
			return e
		}
	}
	p.ActivationUntil = end
	return permission.Publish(ctx, tx, p.targets(), "activation", at)
}
func (p *publication) commit(ctx context.Context, tx *sql.Tx, at int64, mode string) error {
	ok, e := permission.Confirmed(ctx, tx, p.targets(), at, false)
	if e != nil {
		return e
	}
	if !ok {
		return wire.ErrReconcile
	}
	ts := p.targets()
	mode, epoch, e := permission.PublicationMode(ctx, tx, ts[0].Scope.Owner, mode)
	if e != nil {
		return e
	}
	for i := range ts {
		if ts[i].ModeEpoch != epoch {
			return wire.ErrConflict
		}
		if e = permission.Check(ctx, tx, ts[i], at); e != nil {
			return e
		}
		ts[i].Mode = mode
		ts[i].ActivationUntil = 0
		ts[i].Purpose = "current"
	}
	return permission.Publish(ctx, tx, ts, "committed", at)
}

func (p *publication) add(a *App, o wire.Owner, epoch, user, grant, tunnel, node int64, port int, role, protocol string, config wire.Bundle, rate wire.Price) error {
	site, _, ok := a.permissions.Connected(node)
	if !ok || !site.Valid() || len(config.Services) == 0 {
		return wire.ErrReconcile
	}
	id := wire.Fingerprint("resource-v2", []any{p.Op, site, o, role, config.Names()})
	s := wire.Scope{Owner: o, PolicyEpoch: epoch, PathRev: p.Revision, ConfigDigest: config.Digest(), Object: wire.Object{
		Site: site, Engine: "gost", ResourceID: id, Generation: p.Revision, Port: port, Role: role, Protocol: protocol, Address: config.Services[0].Addr}}
	t := permission.Target{Scope: s, OpID: p.Op, UserID: user, GrantID: grant, TunnelID: tunnel, ModeEpoch: 1, Mode: wire.Autonomous, Purpose: "current", Price: rate}
	if role == "entry" {
		t.LimitName = config.Services[0].Limiter
		for _, svc := range config.Services {
			key := wire.StreamKey{Site: site, StreamID: wire.Fingerprint("gost-meter", []string{id, svc.Name}), MeterEpoch: p.Revision}
			m := wire.Meter{Owner: o, Stream: key, Generation: p.Revision, Engine: "gost", ServiceName: svc.Name, ResourceID: id, UserID: user, GrantID: grant, TunnelID: tunnel, StatsOnly: o.OwnerKind == "chain",
				BindingID: wire.Fingerprint("gost-binding", []any{key, tunnel, grant}), MeterBasis: "gost_payload", OriginRef: p.Op}
			if !m.Valid() || !rate.Valid() {
				return wire.ErrInvalid
			}
			t.Meters = append(t.Meters, m)
		}
	}
	p.Members = append(p.Members, member{t, config})
	return nil
}
func (p *publication) link() error {
	// Input order is exit to entry. The immediate successor's confirmation
	// carries its own lower deadline and the digest of the full path.
	var path []wire.Scope
	for _, m := range p.Members {
		path = append(path, m.Target.Scope)
	}
	digest := wire.Fingerprint("path-members", path)
	for i := range p.Members {
		s := &p.Members[i].Target
		s.Scope.MemberDigest = digest
		if i > 0 && s.Scope.Object.Role != "probe" {
			s.Required = []wire.Scope{p.Members[i-1].Target.Scope}
		}
		if !s.Valid() {
			return wire.ErrInvalid
		}
	}
	return nil
}
func startingPrice(tunnel Row) wire.Price {
	return wire.Price{Ratio: tunnel.S("traffic_ratio"), FlowMode: tunnel.I("flow"), PricingRev: 1}
}

// An interrupted prepare may predate a tunnel price change. No bytes
// have been admitted yet. Bind the first interval to the same locked
// tunnel row Register checks. A resumed stream keeps its own history.
func (p *publication) priceNewStreams(tunnel Row) error {
	if p.Reuse {
		return nil
	}
	if p.ActivationUntil != 0 {
		return wire.ErrConflict
	}
	rate := startingPrice(tunnel)
	if !rate.Valid() {
		return wire.ErrInvalid
	}
	for i := range p.Members {
		t := &p.Members[i].Target
		if t.TunnelID != tunnel.I("id") {
			return wire.ErrConflict
		}
		t.Price = rate
	}
	return nil
}

func (a *App) planForward(ctx context.Context, tx *sql.Tx, d *deployment) error {
	s := d.Next
	o := wire.Owner{OwnerKind: "forward", OwnerID: d.id()}
	prev, e := permission.Targets(ctx, tx, o)
	if e != nil {
		return e
	}
	base, e := store.One(ctx, tx, "SELECT desired_rev,confirmed_rev,policy_epoch FROM forward WHERE id=? FOR UPDATE", d.id())
	if e != nil {
		return e
	}
	for _, k := range []string{"desired_rev", "confirmed_rev", "policy_epoch"} {
		d.Old.Rule[k] = base.I(k)
	}
	it, e := permission.ReadIntent(ctx, tx, o)
	if e != nil {
		return e
	}
	if it.S("scope_ref") != "" || it.S("intent") == permission.Deleted ||
		it.S("intent") == permission.Disabled && d.Mode != "resume" && !d.pausedGostEdit() && !pausedRollback(d.Mode, d.Old.Rule, s.Rule) {
		return wire.ErrRestricted
	}
	epoch := max(base.I("policy_epoch"), it.I("policy_epoch"))
	if it.S("intent") != permission.Enabled || epoch == 0 {
		epoch++
	}
	p := &publication{Op: d.Token, Before: base.I("policy_epoch"), Revision: max(base.I("desired_rev"), base.I("confirmed_rev")) + 1}
	d.Plan = p
	for _, v := range prev {
		if v.Purpose == "current" {
			p.Previous = append(p.Previous, v)
		}
	}
	// A migrated pause has no v2 members. A local pause can still own
	// stopped listeners. Verify the stop before journaling their retirement,
	// so a retry after retiring one end does not need its old stop proof.
	if d.pausedGostEdit() {
		if it.S("intent") != permission.Paused && it.S("intent") != permission.Disabled || it.I("policy_epoch") != p.Before || len(prev) != len(p.Previous) {
			return wire.ErrRestricted
		}
		if len(prev) != 0 {
			stopped, err := permission.Confirmed(ctx, tx, prev, millis(), true)
			if err != nil {
				return err
			}
			if !stopped {
				return reject("原监听尚未确认停流，请稍后重试")
			}
		}
		p.Transition = "editPaused"
		return nil
	}
	// No members may be prepared or authorized for a stopped handoff.
	if d.PreviousStatus == 0 && d.Old.Rule.S("effective_engine") == "nftables" {
		p.Transition = "editPaused"
		return nil
	}
	uid, gid, tid := s.Rule.I("user_id"), s.Grant.I("id"), s.Tunnel.I("id")
	rate := startingPrice(s.Tunnel)
	key := a.Auth.Keys.EchoKey()
	b := wire.Bundle{Services: s.ingress(key)}
	if s.dual() {
		if e = p.add(a, o, epoch, uid, gid, tid, s.Exit.I("id"), int(s.Rule.I("out_port")), "exit", s.Tunnel.S("protocol"), wire.Bundle{Services: s.outgoing(key)}, rate); e != nil {
			return e
		}
		b.Chains = []gost.ChainConfig{*s.chain()}
	}
	if e = p.add(a, o, epoch, uid, gid, tid, s.Entry.I("id"), int(s.Rule.I("in_port")), "entry", "tcp+udp", b, rate); e != nil {
		return e
	}
	if e = p.link(); e != nil {
		return e
	}
	if d.Mode == "resume" {
		p.reuse(p.Previous, epoch, base.I("confirmed_rev"))
	}
	return nil
}

func (a *App) publicationMode() string {
	if a.maintenance() {
		return wire.Online
	}
	return wire.Autonomous
}

func (a *App) changeResource(ctx context.Context, t permission.Target, op, action string) (wire.Applied, error) {
	cmd := wire.ResourceCommand{Scope: t.Scope}
	if action == "hold" || action == "release" {
		cmd.HoldID = op
	}
	cmd.Sign(op, action, action)
	return a.permissions.Execute(ctx, &cmd)
}
func (a *App) retire(ctx context.Context, t permission.Target, op string) error {
	cmd, e := retirement(ctx, a.DB, t, op)
	if e != nil {
		return e
	}
	if e = permission.ResumeRetirement(ctx, a.DB, &cmd); e != nil {
		return e
	}
	answer, e := a.permissions.Execute(ctx, &cmd)
	if e != nil {
		return e
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := confirmRelease(ctx, tx, t, cmd, answer); e != nil {
			return e
		}
		return permission.Retire(ctx, tx, t.Scope, millis())
	})
}

// A stopped two-ended rule may have committed the entry retirement before
// losing contact with the exit. A completed step is not replayable forever.
// Skip only a durable retirement of the exact member in this saved plan.
func (a *App) closeStoppedForward(ctx context.Context, d deployment) error {
	for _, t := range ingressFirst(d.Plan.Previous) {
		s := t.Scope
		if s.Owner != (wire.Owner{OwnerKind: "forward", OwnerID: d.id()}) || s.Object.Engine != "gost" {
			return wire.ErrConflict
		}
		r, err := store.One(ctx, a.DB, "SELECT * FROM resource_authority WHERE scope_key=? AND owner_kind='forward' AND owner_id=? AND node_id=? AND generation=?", permission.Key(s), d.id(), s.Object.Site.NodeID, s.Object.Generation)
		if err != nil {
			return err
		}
		match, err := permission.Decode(r)
		if err != nil || match.Scope != s || r.I("blocked_at") <= 0 || r.I("applied_until") != 0 || r.I("planned_until") != 0 {
			return wire.ErrReconcile
		}
		if r.S("purpose") == "retired" {
			continue
		}
		if r.S("purpose") != "current" {
			return wire.ErrConflict
		}
		if err = a.retire(ctx, t, "close-"+d.Plan.Op); err != nil {
			return err
		}
	}
	return nil
}

func (a *App) preflightPublication(ctx context.Context, d deployment) error {
	if !a.validChange(ctx, d, d.Next) {
		return store.ErrConflict
	}
	if d.Impact != nil && d.Plan.Transition == "" {
		v, e := a.handoff(ctx, a.DB, d.Old, d.Next, millis())
		if e != nil {
			return e
		}
		if e = verifyImpact(d, v); e != nil {
			return e
		}
	}
	return a.ensureSpeed(ctx, d.Next)
}
func (a *App) decideForward(ctx context.Context, d *deployment) error {
	p := d.Plan
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		l, f, e := lockedForward(ctx, tx, d.id())
		if e != nil {
			return e
		}
		if f.I("status") != -3 || f.I("policy_epoch") != p.Before || f.I("desired_rev") != d.Old.Rule.I("desired_rev") {
			return store.ErrConflict
		}
		s, e := loadSpec(ctx, tx, d.Next.Rule, l.Owner, true)
		if e != nil {
			return e
		}
		if e = settleSpec(l, s); e != nil {
			return e
		}
		if handoffVersion(s, "gost") != handoffVersion(d.Next, "gost") || !allowed(s, millis()) {
			return store.ErrConflict
		}
		o := wire.Owner{OwnerKind: "forward", OwnerID: d.id()}
		epoch, e := permission.Intent(ctx, tx, o, permission.Enabled, "approve-"+d.Mode, millis())
		if e != nil {
			return e
		}
		if epoch != p.Members[0].Target.Scope.PolicyEpoch {
			return store.ErrConflict
		}
		if e = p.priceNewStreams(s.Tunnel); e != nil {
			return e
		}
		if e = p.decide(ctx, tx, millis()); e != nil {
			return e
		}
		if e = store.RequireOne(ctx, tx, "UPDATE forward_operation SET switch_config=? WHERE forward_id=? AND token=? AND operation_type='deploy'", d.draft(), d.id(), p.Op); e != nil {
			return e
		}
		d.Old.Rule["policy_epoch"] = epoch
		return nil
	})
}
func (a *App) runPublication(ctx context.Context, d deployment) error {
	// Recovery never starts a replacement. The live submitter alone may
	// advance an automatic listener to another candidate.
	return a.publishAttempt(ctx, d, false)
}

func (a *App) publishAttempt(ctx context.Context, d deployment, offerRetry bool) error {
	p := d.Plan
	if p == nil || len(p.Members) == 0 && p.Transition != "editPaused" || p.Op == "" || d.Token != p.Op {
		return wire.ErrInvalid
	}
	if p.Transition == "editPaused" {
		switch {
		case p.Switch != "":
			if err := a.closePaused(ctx, p); err != nil {
				return err
			}
		case d.pausedGostEdit():
			if err := a.closeStoppedForward(ctx, d); err != nil {
				return err
			}
		default:
			return wire.ErrInvalid
		}
		return a.finishGost(ctx, d, d.Next, 0)
	}
	if p.ActivationUntil > 0 && millis() >= p.ActivationUntil {
		if p.Switch != "" {
			return a.expireEngine(ctx, p)
		}
		return a.expireForward(ctx, d)
	}
	if p.ActivationUntil == 0 {
		if e := a.preflightPublication(ctx, d); e != nil {
			return a.rejectForward(ctx, d, e, false)
		}
		if e := p.prepare(ctx, a); e != nil {
			return a.rejectForward(ctx, d, e, offerRetry)
		}
		if !p.Reuse && len(p.Previous) > 0 {
			if e := a.replaceOld(ctx, d); e != nil {
				return e
			}
		}
		if e := a.decideForward(ctx, &d); e != nil {
			return fmt.Errorf("decision: %w", e)
		}
	}
	if e := a.permissions.Await(ctx, p.targets(), false); e != nil {
		return fmt.Errorf("activation: %w", e)
	}
	if p.Switch == "" {
		if e := a.closePrevious(ctx, p); e != nil {
			return e
		}
	}
	return a.finishGost(ctx, d, d.Next, 1)
}

func (c *Call) publishForward(d deployment) Result {
	a := c.App
	ctx, cancel := context.WithTimeout(a.ctx, 14*time.Second)
	defer cancel()
	root := d.Plan.CreateRequest
	for attempt := 1; ; attempt++ {
		e := a.publishAttempt(ctx, d, root != "" && attempt < maxCreateAttempts)
		if e == nil {
			break
		}
		if declined, ok := e.(*declinedForward); ok {
			if next, staged := c.replaceBusyPort(ctx, declined); staged {
				defer c.rules.release(next.id())
				d = next
				continue
			}
			// No replacement was committed (or commit is uncertain). Only a
			// successful compare-and-delete can report a terminal refusal.
			e = a.finishDecline(ctx, declined, wire.ErrListen)
		}
		if clean, ok := e.(*cleanedCreate); ok {
			return c.rejectedCreate(root, clean.refusal)
		}
		if e == wire.ErrListen {
			return Fail(e.Error())
		}
		if e == errUpdatedImpact {
			return Reply(409, e.Error(), nil)
		}
		a.reasons.Store(d.id(), "正在核实监听与计量状态")
		return pendingPublication("forward", d.id(), e)
	}
	if d.Plan.Transition != "editPaused" {
		if e := a.awaitCommitted(ctx, d.Plan); e != nil {
			return pendingPublication("authority", d.id(), e)
		}
	}
	a.reasons.Delete(d.id())
	return OK(nil)
}
func (a *App) awaitCommitted(ctx context.Context, p *publication) error {
	ts := p.targets()
	mode, _, e := permission.PublicationMode(ctx, a.DB, ts[0].Scope.Owner, a.publicationMode())
	if e != nil {
		return e
	}
	for i := range ts {
		ts[i].Mode = mode
		ts[i].Purpose = "current"
		ts[i].ActivationUntil = 0
	}
	return a.permissions.Await(ctx, ts, false)
}

func (a *App) stopPublished(ctx context.Context, o wire.Owner, remove bool, op string, pending *publication) (bool, error) {
	ts, e := permission.Targets(ctx, a.DB, o)
	if e != nil {
		return false, e
	}
	if len(ts) > 0 {
		if e = a.permissions.Await(ctx, ts, true); e != nil {
			return true, e
		}
	}
	// A pause or deletion may win before the trial is authorized. Fence
	// every preparation that might have reached a node, including those
	// without replies, without allocating a meter or touching another rule.
	if pending != nil && pending.ActivationUntil == 0 && !pending.Reuse {
		if e = pending.cancelPrepared(ctx, a); e != nil {
			return true, e
		}
		if len(ts) == 0 {
			return true, nil
		}
	}
	if len(ts) == 0 {
		return false, nil
	}
	revs, err := permission.StopRevisions(ctx, a.DB, ts)
	if err != nil {
		return true, err
	}
	if revs == nil {
		return true, wire.ErrReconcile
	}
	for _, t := range ts {
		if remove || t.Purpose != "current" {
			if e = a.retire(ctx, t, control.RetireID(t.Scope, revs[permission.Key(t.Scope)])); e != nil {
				return true, e
			}
		}
	}
	return true, nil
}
func (a *App) receiveGaps(ctx context.Context, ev wire.Evidence) error {
	for _, gap := range ev.Gaps {
		if gap.Stream.Site != ev.Site {
			return wire.ErrInvalid
		}
		row, e := store.One(ctx, a.DB, "SELECT identity_json,state FROM meter_stream WHERE stream_key=?", gap.Stream.Key())
		if e != nil {
			return e
		}
		var m wire.Meter
		if json.Unmarshal([]byte(row.S("identity_json")), &m) != nil || m.Stream != gap.Stream || m.BindingID != gap.BindingID {
			return wire.ErrInvalid
		}
		if row.S("state") == "gap" {
			continue
		}
		if e = a.DB.Tx(ctx, func(tx *sql.Tx) error { return billing.ReportGap(ctx, tx, m, gap, millis()) }); e != nil {
			return e
		}
	}
	return nil
}

func registerMeters(ctx context.Context, tx *sql.Tx, t *permission.Target, at int64) error {
	for _, m := range t.Meters {
		if e := billing.Register(ctx, tx, m, t.Price, at); e != nil {
			return fmt.Errorf("meter registration: %w", e)
		}
	}
	if len(t.Meters) > 0 {
		v, e := billing.Origin(ctx, tx, t.Meters[0], t.Price, at)
		if e != nil {
			return e
		}
		t.Origin = v
	}
	return nil
}
