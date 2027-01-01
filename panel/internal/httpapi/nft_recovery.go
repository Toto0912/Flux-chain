package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type recoveryQueue struct {
	candidates sync.Map // nft.OwnerRef -> recoveryNote
	nodes      claims
}
type recoveryNote struct {
	generation int64
	issue      string
	failures   int
	window     time.Time
	inWindow   int
	due        time.Time
}

func (q *recoveryQueue) hint(o nft.OwnerRef, gen int64) {
	if o.ID <= 0 || (o.Kind != "forward" && o.Kind != "chain") || gen < 1 {
		return
	}
	for {
		old, ok := q.candidates.LoadOrStore(o, recoveryNote{generation: gen})
		if !ok || old.(recoveryNote).generation >= gen {
			return
		}
		if q.candidates.CompareAndSwap(o, old, recoveryNote{generation: gen}) {
			return
		}
	}
}

// A complete, authenticated inventory is a hint, never deletion authority.
// Resolve scope from the database so even an incorrect owner or generation
// in a node report cannot displace another owner's pending audit.
func (a *App) nftInventory(ctx context.Context, i session.Info, inv wire.Inventory) error {
	if a.managed {
		return nil
	} // managed evidence is correlated by scope and instance
	if inv.Complete == nil || !*inv.Complete || inv.Instance == "" || !a.current(i.NodeID, i.ID) {
		return nil
	}
	if boot := i.Hello.Startup.InstanceID; boot != "" && boot != inv.Instance {
		return engine.ErrIdentity
	}
	if cap, ok := a.live(i.NodeID); ok && cap.InstanceID != inv.Instance {
		return engine.ErrIdentity
	}
	received := make(map[string]nft.InventoryEntry, len(inv.Resources))
	for _, r := range inv.Resources {
		if r.ResourceID == "" || received[r.ResourceID].ResourceID != "" {
			return wire.ErrInvalid
		}
		received[r.ResourceID] = r
	}
	rows, e := store.Rows(ctx, a.DB, `SELECT r.owner_kind,r.owner_id,r.generation,r.resource_id,r.protocol,r.meter_epoch,`+store.OriginSQL+` AS origin
 FROM engine_resource r JOIN engine_operation o ON o.op_id=r.op_id WHERE r.node_id=? AND r.engine='nftables' AND r.state='active' AND o.phase='CONFIRMED' AND NOT EXISTS(SELECT 1 FROM resource_authority a WHERE a.owner_kind=r.owner_kind AND a.owner_id=r.owner_id AND a.purpose<>'retired')`, i.NodeID)
	if e != nil {
		return e
	}
	for _, r := range rows {
		if !a.current(i.NodeID, i.ID) {
			return session.ErrUnknown
		}
		if r.S("origin") != inv.Instance {
			continue
		}
		x, found := received[r.S("resource_id")]
		if !found || x.State != "active" || x.LeaseUntil <= millis() || x.OwnerKind != r.S("owner_kind") || x.OwnerID != r.I("owner_id") || x.Generation != r.I("generation") || x.Transport != r.S("protocol") || x.MeterEpoch != r.I("meter_epoch") {
			a.recovery.hint(nft.OwnerRef{Kind: r.S("owner_kind"), ID: r.I("owner_id")}, r.I("generation"))
		}
	}
	return nil
}

// Offline nodes and incomplete audits are waits. Only actual failed
// publications count toward the forward's ten-minute circuit breaker.
func (n recoveryNote) failed(now time.Time, kind, issue string, penalty bool) recoveryNote {
	n.issue = issue
	wait := engine.RecoveryDelay(0)
	if penalty {
		n.failures++
		wait = engine.RecoveryDelay(n.failures)
		if kind == "forward" {
			if n.window.IsZero() || now.Sub(n.window) >= 10*time.Minute {
				n.inWindow = 0
				n.window = now
			}
			n.inWindow++
			delays := []time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 5 * time.Minute}
			wait = delays[min(len(delays)-1, n.failures-1)]
			if n.inWindow >= 3 {
				wait = 10 * time.Minute
				n.issue = "CIRCUIT_OPEN"
			}
		}
	}
	n.due = now.Add(wait)
	return n
}
func recoveryIssue(e error) string {
	switch {
	case errors.Is(e, engine.ErrAccounting):
		return "USAGE_PENDING"
	case errors.Is(e, engine.ErrIdentity):
		return "INSTANCE_CHANGED"
	case errors.Is(e, engine.ErrColdClock):
		return "CLOCK_ANOMALY"
	case errors.Is(e, engine.ErrClock):
		return "CLOCK_UNCONFIRMED"
	case errors.Is(e, engine.ErrGuarded):
		return "FENCED"
	case errors.Is(e, engine.ErrBindings):
		return "BINDING_CHANGED"
	default:
		return "UNCONFIRMED"
	}
}
func (a *App) ownerClaim(o nft.OwnerRef) *claims {
	if o.Kind == "chain" {
		return &a.chains
	}
	return &a.rules
}

func (a *App) recoverOwner(ctx context.Context, o nft.OwnerRef, rev int64) (string, bool) {
	claims := a.ownerClaim(o)
	if claims.busy(o.ID) {
		return "UNCONFIRMED", false
	}
	table := "forward"
	if o.Kind == "chain" {
		table = "forward_chain"
	}
	row, err := store.One(ctx, a.DB, "SELECT * FROM "+table+" WHERE id=?", o.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false
	}
	if err != nil {
		return "UNCONFIRMED", false
	}
	if row.I("status") != 1 || row.I("confirmed_rev") != rev || row.I("desired_rev") != rev || row.S("effective_engine") != "nftables" || row.S(o.Kind+"_engine") != "nftables" {
		return "", false
	}
	pending, err := exists(ctx, a.DB, `SELECT 1 FROM engine_switch WHERE owner_kind=? AND owner_id=? AND finished_at IS NULL
 UNION ALL SELECT 1 FROM engine_operation WHERE owner_kind=? AND owner_id=? AND phase NOT IN ('DONE','ROLLED_BACK','FAILED','CONFIRMED')
 UNION ALL SELECT 1 FROM forward_operation WHERE ?='forward' AND forward_id=?
 UNION ALL SELECT 1 FROM chain_cleanup WHERE ?='chain' AND chain_id=?`, o.Kind, o.ID, o.Kind, o.ID, o.Kind, o.ID, o.Kind, o.ID)
	if err != nil || pending {
		return "UNCONFIRMED", false
	}
	proof, err := engine.RecoverySource(ctx, a.DB, o, rev, 0)
	if err != nil {
		return recoveryIssue(err), false
	}
	j := proof.Job
	if j.Epoch != row.I("policy_epoch") || j.Next.I("user_id") != row.I("user_id") {
		return "UNCONFIRMED", false
	}
	var p *preflight
	var actual engine.Group
	selected := []int64{j.Entry}
	if j.Chain() {
		if _, err := chainDeadline(ctx, a.DB, row.I("user_id")); err != nil {
			return "AUTH_REQUIRED", false
		}
		l, e := loadLayout(ctx, a.DB, row)
		var meta Row
		if e != nil || l.Entry != j.Entry || l.Index() < 0 || l.Index() >= len(l.Paths) || wire.Decode([]byte(row.S("endpoint_ports_json")), &meta) != nil || meta.S("deploymentId") != j.Op || meta.I("confirmedRevision") != j.Rev || meta.I("policyEpoch") != j.Epoch {
			return "UNCONFIRMED", false
		}
		selected = append(selected, l.Paths[l.Index()].IDs()...)
		p = a.chainCheck(l.Definition)
		if p.Eligible {
			actual, _, err = p.compiler(l, "").Compile(j.Stamp, l.Index(), l.Paths[l.Index()].Active)
			if err != nil {
				return "BINDING_CHANGED", false
			}
		}
	} else {
		s, e := loadSpec(ctx, a.DB, row, nil, false)
		if e == nil && !allowed(s, millis()) {
			if a.stopUnauthorized(ctx, row) == nil {
				return "", false
			}
			return "AUTH_REQUIRED", false
		}
		if e != nil || s.Entry.I("id") != j.Entry || s.Grant.I("speed_id") > 0 {
			return "AUTH_REQUIRED", false
		}
		p = a.forwardCheck(s)
		if p.Eligible {
			actual = p.ordinary(s, "").Compile(j.Stamp)
		}
	}
	for _, node := range j.Order {
		peer, e := a.peer(node)
		if e != nil {
			return "UNCONFIRMED", false
		}
		if peer.InstanceID != j.Origins[node].InstanceID {
			return "INSTANCE_CHANGED", false
		}
		proof.Sources[node] = peer
	}
	if !p.Eligible {
		if slices.Contains(p.Codes, "CHAIN_ADDRESS_CONFLICT") {
			return "BINDING_CHANGED", false
		}
		return "UNCONFIRMED", false
	}
	if err = proof.Match(actual); err != nil {
		return recoveryIssue(err), false
	}
	// Don't hold a database lock or the interactive edit claim during the audit.
	for _, n := range j.Order {
		if !a.recovery.nodes.claim(n) {
			return "UNCONFIRMED", false
		}
		defer a.recovery.nodes.release(n)
	}
	interrupted, standby := false, false
	for _, n := range j.Order {
		peer := proof.Sources[n]
		if _, err = peer.Sync(ctx); err != nil {
			return "CLOCK_UNCONFIRMED", false
		}
		off, e := proof.Inspect(ctx, peer, j.Epoch, false)
		if e != nil {
			return recoveryIssue(e), false
		}
		proof.Stopped[n] = off
		if off {
			if slices.Contains(selected, n) {
				interrupted = true
			} else {
				standby = true
			}
		}
	}
	if !p.current(a) {
		return "UNCONFIRMED", false
	}
	if !interrupted && !standby {
		return "", false
	}
	if !claims.claim(o.ID) {
		return "UNCONFIRMED", false
	}
	c := &Call{App: a, Ctx: ctx, Body: Row{"id": o.ID}, editGuard: claims, source: proof}
	defer func() {
		if c.editGuard != nil {
			claims.release(o.ID)
		}
	}()
	if !interrupted {
		// Never interrupt the entry or bump the whole deployment for a standby.
		if e := a.restoreStandby(ctx, proof, row, p); e != nil {
			return "STANDBY_PENDING", true
		}
		return "", false
	}
	next := row.Copy()
	next["updated_time"] = max(millis(), row.I("updated_time")+1)
	var result Result
	if j.Chain() {
		next["last_probe_time"] = 0
		result = a.registerChain(c, engine.AutoRecover, row, next)
	} else {
		result = a.registerForward(c, engine.AutoRecover, "", row, next)
	}
	if result.Code == 0 || result.Code == 202 {
		a.leases.changed()
		return "", false
	}
	return "UNCONFIRMED", result.Code != 409
}

// Settle a crossed cycle before stopping a rule whose saved status no
// longer agrees with the current account or grant.
func (a *App) stopUnauthorized(ctx context.Context, prior Row) error {
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		l, r, err := lockedForward(ctx, tx, prior.I("id"))
		if err != nil {
			return err
		}
		if r.I("status") != 1 || r.I("updated_time") != prior.I("updated_time") || r.I("confirmed_rev") != prior.I("confirmed_rev") || r.I("desired_rev") != r.I("confirmed_rev") {
			return store.ErrConflict
		}
		s, err := loadSpec(ctx, tx, r, l.Owner, true)
		if err != nil {
			return err
		}
		if err = settleSpec(l, s); err != nil {
			return err
		}
		if allowed(s, millis()) {
			return nil
		}
		if a.managed {
			// Takeover does not run the regular expiry worker. Persist the
			// disqualification and the denial before asking a node to stop.
			if l.Owner.I("role_id") != 0 {
				for _, subject := range []Row{l.Owner, s.Grant} {
					if subject == nil || billing.Valid(subject, l.Now.UnixMilli()) {
						continue
					}
					if subject.I("status") == 1 && subject.I("exp_time") <= l.Now.UnixMilli() {
						return l.Expire(subject)
					}
					return l.Block(subject)
				}
			}
			if _, err = permission.Intent(ctx, tx, wire.Owner{OwnerKind: "forward", OwnerID: r.I("id")}, permission.Disabled, "revoked", millis()); err != nil {
				return err
			}
		}
		return markStopping(ctx, tx, r, "pause")
	})
}
