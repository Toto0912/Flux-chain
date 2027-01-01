package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

func (c *Call) stopNFTChain(old Row, mode string) Result {
	id := old.I("id")
	kind := "nft-" + mode
	res := c.local(func(tx *sql.Tx) error {
		if old.S("pending_operation") != "" {
			prev := old.S("pending_operation")
			if !recoveryStage(prev) && prev != pathJournal && prev != "switch-gost" && prev != "nft-deploy" && prev != "nft-route" && prev != "nft-pause" && prev != kind {
				return reject("转发链尚有待核实操作")
			}
			if e := store.RequireOne(c.Ctx, tx, "UPDATE chain_cleanup SET kind=? WHERE chain_id=? AND kind=?", kind, id, prev); e != nil {
				return e
			}
		} else {
			if e := lockChain(c.Ctx, tx, old); e != nil {
				return e
			}
			if e := createJournal(c.Ctx, tx, id, kind, nil, old); e != nil {
				return e
			}
		}
		if e := recordStop(c.Ctx, tx, "chain", id, mode); e != nil {
			return e
		}
		return store.RequireOne(c.Ctx, tx, "UPDATE forward_chain SET status=0,updated_time=? WHERE id=?", millis(), id)
	})
	if res.Code != 0 {
		return res
	}
	c.routes.forget(id)
	ctx, cancel := context.WithTimeout(c.ctx, 25*time.Second)
	defer cancel()
	if e := c.completeChainStop(ctx, id, kind); e != nil {
		return chainWaiting("正在等待节点清理确认。" + nftMessage(e))
	}
	if mode == "delete" {
		return OK(nil)
	}
	return chainResult(c, id)
}
func (a *App) completeChainStop(ctx context.Context, id int64, kind string) error {
	remove := kind == "nft-delete"
	owner := nft.OwnerRef{Kind: "chain", ID: id}
	task, err := engine.LoadSwitch(ctx, a.DB, owner)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// Keep claims until both engines have acknowledged cleanup of the candidate.
	cleared := a.managed || task == nil || a.drainChain(ctx, id, false)
	if e := a.stopResources(ctx, owner, cleared && (remove || task != nil)); e != nil {
		return e
	}
	if !cleared {
		return engine.ErrEvidence
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		// Cancelling a GOST handoff removes both the ingress and the
		// downstream services. No active paths remain for inventory
		// repair. Retain the selected index and reserve the old ports
		// until the next explicit deployment.
		if !a.managed && !remove && task != nil && task.Target == "nftables" {
			if err := store.RequireOne(ctx, tx, "UPDATE forward_chain SET paths_json='[]',last_probe_time=0 WHERE id=? AND status=0 AND effective_engine='gost'", id); err != nil {
				return err
			}
		}
		if err := cancelSwitch(ctx, tx, "chain", id); err != nil {
			return err
		}
		return finishJournal(ctx, tx, id, kind, remove)
	})
}

func (a *App) stopResources(ctx context.Context, o nft.OwnerRef, remove bool) error {
	return a.retireResources(ctx, o, remove, nil)
}
func (a *App) retireResources(ctx context.Context, o nft.OwnerRef, remove bool, t *engine.Transition) error {
	return a.retireMode(ctx, o, remove, t, false)
}

// settleOnly retires the old generation without releasing the business ports.
func (a *App) retireMode(ctx context.Context, o nft.OwnerRef, remove bool, t *engine.Transition, settleOnly bool) error {
	// A pause fences the current generation and retains its port ownership.
	// A cancellation also covers uncommitted rows on a different tunnel.
	table := "forward"
	if o.Kind == "chain" {
		table = "forward_chain"
	}
	var rev, epoch int64
	retire := remove || settleOnly
	if e := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		f, e := store.One(ctx, tx, "SELECT policy_epoch,desired_rev FROM "+table+" WHERE id=? FOR UPDATE", o.ID)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		rows, e := store.Rows(ctx, tx, "SELECT policy_epoch,generation FROM engine_resource WHERE owner_kind=? AND owner_id=?", o.Kind, o.ID)
		if e != nil {
			return e
		}
		var floor int64
		rev = f.I("desired_rev")
		for _, r := range rows {
			floor = max(floor, r.I("policy_epoch"))
			rev = max(rev, r.I("generation"))
		}
		epoch = f.I("policy_epoch")
		if epoch <= floor {
			rev, epoch, e = engine.Advance(ctx, tx, o, rev, floor, millis(), false)
			if e != nil {
				return e
			}
			if f != nil {
				if e = store.RequireOne(ctx, tx, "UPDATE "+table+" SET policy_epoch=? WHERE id=?", epoch, o.ID); e != nil {
					return e
				}
				// A paused owner has no subsequent publication to
				// advance its intent. Preserve the denial at the same floor.
				if a.managed {
					if _, e = tx.ExecContext(ctx, "UPDATE rule_intent SET policy_epoch=?,updated_at=? WHERE owner_kind=? AND owner_id=? AND policy_epoch=? AND intent<>'enabled'", epoch, millis(), o.Kind, o.ID, f.I("policy_epoch")); e != nil {
						return e
					}
				}
			}
		}
		// This owner has a durable stop intent. A background replay cannot
		// activate an earlier command even if the first fence response is lost.
		_, e = tx.ExecContext(ctx, `UPDATE engine_operation SET phase='BLOCKED',failure_category='CLEANUP_PENDING',updated_at=? WHERE owner_kind=? AND owner_id=? AND rev<=? AND phase IN ('PLANNED','PREPARED','DOWNSTREAM_READY','ENTRY_COMMITTED','APPLY_UNCONFIRMED')`, millis(), o.Kind, o.ID, rev)
		// A cancelled successor may already have raised the local revision,
		// even when its last receipt never reached the database. Settle both
		// generations and retain the paused rule's ports. Resume will register
		// a new generation above the durable floor on every node.
		if e == nil && !remove && !settleOnly {
			retire, e = exists(ctx, tx, `SELECT 1 FROM engine_operation WHERE owner_kind=? AND owner_id=? AND rev=? AND (operation_kind=? OR ?) AND phase='BLOCKED' AND failure_category='CLEANUP_PENDING'`, o.Kind, o.ID, rev, engine.AutoRecover, a.managed)
		}
		return e
	}); e != nil {
		return e
	}
	rows, e := store.Rows(ctx, a.DB, `SELECT * FROM engine_resource WHERE owner_kind=? AND owner_id=? ORDER BY role IN ('entry','forward') DESC,node_id,generation`, o.Kind, o.ID)
	if e != nil {
		return e
	}
	raw := rows
	if a.managed && t == nil && !settleOnly {
		owner := wire.Owner{OwnerKind: o.Kind, OwnerID: o.ID}
		pending, err := a.switchPreparation(ctx, o)
		if err != nil {
			return err
		}
		if _, e = a.stopPublished(ctx, owner, retire, wire.Fingerprint("close-kernel", owner), pending); e != nil {
			return e
		}
		raw, e = a.unpublishedPairs(ctx, o, rows)
		if e != nil {
			return e
		}
	}
	var failed error
	for _, group := range perNode(raw) {
		ids, peer, err := a.groupPeer(ctx, group)
		var receipt nft.PlanReceipt
		if err == nil {
			receipt, err = peer.Lifecycle(ctx, o, "fence", rev, epoch, ids, true)
		}
		if err == nil && retire {
			receipt, err = peer.Lifecycle(ctx, o, "retire", rev, epoch, ids, true)
		}
		if err == nil && o.Kind == "chain" && (!a.managed || t != nil || settleOnly) {
			err = a.removeProbes(ctx, group, false)
		}
		if x := t.Note(ctx, a.DB, group[0].I("node_id"), receipt, err); x != nil {
			return x
		}
		if err != nil {
			failed = err
		}
	}
	if failed != nil {
		return failed
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if retire {
			if t != nil {
				// Keep the complete port set reserved across the ownership change.
				if _, e := tx.ExecContext(ctx, "UPDATE node_port_reservation SET phase='GOST_PENDING',reservation_id=?,resource_ref=NULL WHERE owner_kind=? AND owner_id=?", t.ID, o.Kind, o.ID); e != nil {
					return e
				}
				if e := t.Step(ctx, tx, "DEPLOYING_GOST"); e != nil {
					return e
				}
			}
			at := millis()
			if _, e := tx.ExecContext(ctx, "UPDATE engine_operation SET phase='DONE',updated_at=? WHERE owner_kind=? AND owner_id=? AND phase='CONFIRMED'", at, o.Kind, o.ID); e != nil {
				return e
			}
			if !remove && !settleOnly && t == nil {
				// Every generation has acknowledged retirement. Undo only the
				// interrupted successor's provisional claims. A shared port
				// still belongs to the original ACTIVE reservation. A paused
				// create has no predecessor and must keep its business ports.
				if _, e := tx.ExecContext(ctx, `DELETE p FROM node_port_reservation p
 JOIN engine_operation op ON op.op_id=p.reservation_id AND op.owner_kind=p.owner_kind AND op.owner_id=p.owner_id
 JOIN engine_resource r ON r.op_id=op.op_id AND r.owner_kind=op.owner_kind AND r.owner_id=op.owner_id AND r.generation=op.rev AND r.node_id=p.node_id
 WHERE p.owner_kind=? AND p.owner_id=? AND p.resource_ref IS NULL AND
 ((op.phase='BLOCKED' AND op.failure_category='CLEANUP_PENDING' AND op.operation_kind<>'create' AND p.phase IN ('PREPARING','PREPARED','UNCONFIRMED'))
 OR (op.phase='DONE' AND BINARY p.phase='DRAINING'))`, o.Kind, o.ID); e != nil {
					return e
				}
			}
			if _, e := tx.ExecContext(ctx, "DELETE FROM engine_resource WHERE owner_kind=? AND owner_id=?", o.Kind, o.ID); e != nil {
				return e
			}
			if remove {
				if _, e := tx.ExecContext(ctx, "DELETE FROM node_port_reservation WHERE owner_kind=? AND owner_id=? AND phase NOT LIKE 'GOST%'", o.Kind, o.ID); e != nil {
					return e
				}
			}
			if e := settleRetirement(ctx, tx, rows, raw, a.managed && t == nil && !settleOnly, at); e != nil {
				return e
			}
		} else {
			if _, err := tx.ExecContext(ctx, `UPDATE engine_resource SET state=IF(state='draining','draining','paused'),lease_until=0,updated_at=? WHERE owner_kind=? AND owner_id=?`, millis(), o.Kind, o.ID); err != nil {
				return err
			}
		}
		if !remove {
			if _, err := tx.ExecContext(ctx, `UPDATE node_port_reservation SET phase='ACTIVE',resource_ref=NULL WHERE owner_kind=? AND owner_id=? AND phase NOT IN ('DRAINING','GOST_PENDING','GOST_CLEANUP')`, o.Kind, o.ID); err != nil {
				return err
			}
		}
		// A blocked create can already have individual node acknowledgements.
		// Preserve the absence of a committed publication across later switches.
		_, e := tx.ExecContext(ctx, `UPDATE engine_operation SET phase='DONE',error=NULL,
 failure_category=IF(operation_kind='create','CLEANUP_ONLY',NULL),updated_at=?
 WHERE owner_kind=? AND owner_id=? AND phase='BLOCKED'`, millis(), o.Kind, o.ID)
		return e
	})
}
func perNode(rows []Row) [][]Row {
	groups := [][]Row{}
	positions := map[int64]int{}
	for _, r := range rows {
		node := r.I("node_id")
		i, ok := positions[node]
		if !ok {
			i = len(groups)
			positions[node] = i
			groups = append(groups, nil)
		}
		groups[i] = append(groups[i], r)
	}
	return groups
}
func (a *App) groupPeer(ctx context.Context, group []Row) ([]string, engine.Peer, error) {
	n := group[0].I("node_id")
	peer, e := a.peer(n)
	if e != nil {
		return nil, peer, e
	}
	ids := make([]string, 0, len(group))
	verified := map[string]bool{}
	for _, r := range group {
		op := r.S("op_id")
		if op != "" && !verified[op] {
			rec, err := store.One(ctx, a.DB, "SELECT * FROM engine_operation WHERE op_id=?", op)
			if err != nil {
				return nil, peer, err
			}
			if j, err := engine.ReadJob(rec); err == nil {
				if j.Origins[n].InstanceID != peer.InstanceID {
					return nil, peer, engine.ErrIdentity
				}
			} else {
				// Legacy plans have no v2 identity envelope. Use the durable meter
				// identity when it exists; takeover verifies the complete inventory.
				if err = forbid(ctx, a.DB, "计量实例发生变化", `SELECT 1 FROM engine_usage_cursor c JOIN engine_resource r USING(node_id,resource_id,meter_epoch) WHERE r.op_id=? AND r.node_id=? AND c.instance_id<>?`, op, n, peer.InstanceID); err != nil {
					return nil, peer, err
				}
			}
			verified[op] = true
		}
		ids = append(ids, r.S("resource_id"))
	}
	return ids, peer, nil
}

func (a *App) removeProbes(ctx context.Context, group []Row, keepNew bool) error {
	seen := map[string]bool{}
	for _, r := range group {
		if r.S("owner_kind") != "chain" || r.S("protocol") != "tcp" || r.S("role") == "entry" || r.I("probe_port") != 0 {
			continue
		}
		name, node := strings.TrimSuffix(r.S("service_name"), "_tcp"), r.I("node_id")
		if !strings.HasPrefix(name, fmt.Sprintf("fcx_%d_", r.I("owner_id"))) || seen[name] {
			continue
		}
		if keepNew {
			present, e := exists(ctx, a.DB, `SELECT 1 FROM engine_resource WHERE node_id=? AND owner_kind='chain' AND owner_id=? AND service_name=? AND generation<>? AND state NOT IN ('draining','retired') AND probe_port=0`, node, r.I("owner_id"), name, r.I("generation"))
			if e != nil {
				return e
			}
			if present {
				continue
			}
		}
		if e := a.deleteAt(ctx, node, false, name+"_stun"); e != nil {
			return e
		}
		seen[name] = true
	}
	return nil
}

// Drain only superseded resources. Newer generations may reuse a listener,
// so cleanup and reservation release must both be generation-scoped.
func (a *App) cleanupOld(ctx context.Context, o nft.OwnerRef) error {
	if a.managed {
		if err := a.closeCommittedGost(ctx, o); err != nil {
			return err
		}
	}
	table := "forward"
	if o.Kind == "chain" {
		table = "forward_chain"
	}
	f, e := store.One(ctx, a.DB, "SELECT effective_engine,IF(effective_engine='gost',GREATEST(desired_rev,confirmed_rev),confirmed_rev) confirmed_rev,policy_epoch FROM "+table+" WHERE id=?", o.ID)
	if e != nil {
		return e
	}
	rows, e := store.Rows(ctx, a.DB, "SELECT * FROM engine_resource WHERE owner_kind=? AND owner_id=? AND generation<? AND state='draining' ORDER BY role IN ('entry','forward') DESC,node_id", o.Kind, o.ID, f.I("confirmed_rev"))
	if e != nil {
		return e
	}
	if len(rows) == 0 {
		if !a.managed {
			return nil
		}
		if f.S("effective_engine") == "gost" {
			return releaseSwitchedPorts(ctx, a.DB, o)
		}
		return releaseReplacedPorts(ctx, a.DB, o)
	}
	var failed error
	var retired []Row
	if a.managed {
		owner := wire.Owner{OwnerKind: o.Kind, OwnerID: o.ID}
		ts, err := permission.Targets(ctx, a.DB, owner)
		if err != nil {
			return err
		}
		waiting := make(map[int64]bool)
		for _, t := range ts {
			if t.Purpose != "drain" || (t.Scope.Object.Engine != "nftables" && t.Scope.Object.Role != "probe") || t.Scope.Object.Generation >= f.I("confirmed_rev") {
				continue
			}
			busy, err := a.kernelDrainActive(ctx, t)
			if err != nil {
				return err
			}
			if busy {
				waiting[t.Scope.Object.Generation] = true
			}
		}
		for _, t := range ingressFirst(ts) {
			if waiting[t.Scope.Object.Generation] || (t.Scope.Object.Engine != "nftables" && t.Scope.Object.Role != "probe") || t.Scope.Object.Generation >= f.I("confirmed_rev") {
				continue
			}
			if t.Purpose != "held" && t.Purpose != "drain" {
				return wire.ErrReconcile
			}
			retireOp := "close-" + t.ClosingOp
			if t.Purpose == "drain" {
				retireOp = "drain-" + t.ClosingOp
			}
			if err = a.retire(ctx, t, retireOp); err != nil {
				return err
			}
		}
		candidates := rows[:0]
		for _, r := range rows {
			if !waiting[r.I("generation")] {
				candidates = append(candidates, r)
			}
		}
		if len(candidates) == 0 {
			return nil
		}
		raw, err := a.unpublishedPairs(ctx, o, candidates)
		if err != nil {
			return err
		}
		unpublished := map[string]bool{}
		for _, r := range raw {
			unpublished[r.S("resource_id")] = true
		}
		for _, r := range candidates {
			if !unpublished[r.S("resource_id")] {
				retired = append(retired, r)
			}
		}
		// Managed echoes were retired by exact physical identity above.
		// A subsequent GOST rule can already own a same-named service.
		rows = raw
	}
	for _, group := range perNode(rows) {
		ids, p, e := a.groupPeer(ctx, group)
		if e != nil {
			failed = e
			continue
		}
		_, e = p.Lifecycle(ctx, o, "retire", f.I("confirmed_rev"), f.I("policy_epoch"), ids, false)
		if e != nil {
			failed = e
			continue
		}
		if e = a.removeProbes(ctx, group, true); e != nil {
			failed = e
			continue
		}
		retired = append(retired, group...)
	}
	if len(retired) == 0 {
		return failed
	}
	err := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := store.RetireBindings(ctx, tx, retired, false, millis()); e != nil {
			return e
		}
		for _, r := range retired {
			if e := store.RequireOne(ctx, tx, "DELETE FROM engine_resource WHERE node_id=? AND resource_id=? AND generation=? AND state='draining'", r.I("node_id"), r.S("resource_id"), r.I("generation")); e != nil {
				return e
			}
		}
		if failed != nil {
			return nil
		}
		if a.managed && f.S("effective_engine") == "nftables" {
			return releaseReplacedPorts(ctx, tx, o)
		}
		// A newer change must not release the port of an older, busy drain.
		_, e := tx.ExecContext(ctx, `DELETE p FROM node_port_reservation p LEFT JOIN engine_resource r
            ON r.op_id=p.reservation_id AND r.owner_id=p.owner_id AND r.owner_kind=p.owner_kind
            WHERE p.owner_kind=? AND p.owner_id=? AND BINARY p.phase='DRAINING' AND p.resource_ref IS NULL AND r.resource_id IS NULL
 AND NOT EXISTS (SELECT 1 FROM engine_operation op WHERE op.op_id=p.reservation_id AND op.phase NOT IN ('CONFIRMED','DONE'))`, o.Kind, o.ID)
		if e != nil {
			return e
		}
		return nil
	})
	if err != nil {
		return err
	}
	return failed
}

// A pause during an interrupted edit can retire every physical resource
// while the rule keeps its port. A later confirmed edit supersedes that
// claim without leaving an engine_resource for the normal drain worker.
// Recheck the owner and both operations in the delete, including on retry.
func releaseReplacedPorts(ctx context.Context, q store.Queryer, o nft.OwnerRef) error {
	table, pending := "forward", "forward_operation WHERE forward_id=p.owner_id"
	if o.Kind == "chain" {
		table, pending = "forward_chain", "chain_cleanup WHERE chain_id=p.owner_id"
	}
	_, err := q.ExecContext(ctx, `DELETE p FROM node_port_reservation p
 JOIN `+table+` f ON f.id=p.owner_id AND f.effective_engine='nftables' AND f.confirmed_rev=f.desired_rev AND f.status IN (0,1)
 JOIN engine_operation old ON old.op_id=p.reservation_id AND old.owner_kind=p.owner_kind AND old.owner_id=p.owner_id
 JOIN engine_operation cur ON cur.owner_kind=p.owner_kind AND cur.owner_id=p.owner_id AND cur.rev=f.confirmed_rev
 WHERE p.owner_kind=? AND p.owner_id=? AND BINARY p.phase='DRAINING' AND p.resource_ref IS NULL
 AND old.rev<cur.rev AND old.phase IN ('DONE','CONFIRMED') AND cur.phase='CONFIRMED'
 AND NOT EXISTS (SELECT 1 FROM engine_resource r WHERE r.owner_kind=p.owner_kind AND r.owner_id=p.owner_id
 AND (r.op_id=old.op_id OR r.generation=old.rev OR (r.node_id=p.node_id AND (r.port=p.port OR r.probe_port=p.port))))
 AND NOT EXISTS (SELECT 1 FROM resource_authority a WHERE a.owner_kind=p.owner_kind AND a.owner_id=p.owner_id
 AND a.generation=old.rev AND a.purpose<>'retired')
 AND NOT EXISTS (SELECT 1 FROM engine_switch s WHERE s.owner_kind=p.owner_kind AND s.owner_id=p.owner_id AND s.finished_at IS NULL)
 AND NOT EXISTS (SELECT 1 FROM `+pending+`)
 AND NOT EXISTS (SELECT 1 FROM engine_operation w WHERE w.owner_kind=p.owner_kind AND w.owner_id=p.owner_id
 AND (w.phase NOT IN ('CONFIRMED','DONE','ROLLED_BACK','FAILED') OR w.retry_at>0 AND w.phase IN ('CONFIRMED','DONE')))`, o.Kind, o.ID)
	return err
}

// A cancelled publication can have retired both generations before the
// GOST handoff. In that case no draining engine_resource remains to drive
// cleanup. Require the completed switch AND the matching completed kernel
// operation, and leave live, pending and lower-case GOST drains alone.
func releaseSwitchedPorts(ctx context.Context, q store.Queryer, o nft.OwnerRef) error {
	_, err := q.ExecContext(ctx, `DELETE p FROM node_port_reservation p
 JOIN engine_switch s ON s.owner_kind=p.owner_kind AND s.owner_id=p.owner_id
 JOIN engine_operation op ON op.op_id=p.reservation_id AND op.owner_kind=p.owner_kind AND op.owner_id=p.owner_id
 WHERE p.owner_kind=? AND p.owner_id=? AND BINARY p.phase='DRAINING' AND p.resource_ref IS NULL
 AND s.target_engine='gost' AND s.phase='SUCCEEDED' AND s.finished_at IS NOT NULL AND op.phase='DONE' AND op.rev<s.revision
 AND NOT EXISTS (SELECT 1 FROM engine_resource r WHERE r.owner_kind=p.owner_kind AND r.owner_id=p.owner_id
 AND (r.op_id=op.op_id OR r.generation=op.rev OR (r.node_id=p.node_id AND (r.port=p.port OR r.probe_port=p.port))))
 AND NOT EXISTS (SELECT 1 FROM resource_authority a WHERE a.owner_kind=p.owner_kind AND a.owner_id=p.owner_id AND a.generation=op.rev AND a.purpose<>'retired')
 AND NOT EXISTS (SELECT 1 FROM engine_operation w WHERE w.owner_kind=p.owner_kind AND w.owner_id=p.owner_id AND w.phase NOT IN ('CONFIRMED','DONE','ROLLED_BACK','FAILED'))`, o.Kind, o.ID)
	return err
}

func (a *App) drainOld(ctx context.Context) error {
	rows, e := store.Rows(ctx, a.DB, `SELECT owner_kind,owner_id FROM engine_resource WHERE state='draining'
        UNION SELECT owner_kind,owner_id FROM engine_operation WHERE phase IN ('CONFIRMED','DONE') AND retry_at>0 AND failure_category IS NULL
        UNION SELECT owner_kind,owner_id FROM node_port_reservation WHERE BINARY phase='DRAINING' AND resource_ref IS NULL`)
	if e != nil {
		return e
	}
	dispatch(ctx, rows, 6, func(ctx context.Context, r Row) {
		o := nft.OwnerRef{Kind: r.S("owner_kind"), ID: r.I("owner_id")}
		guard := &a.rules
		if o.Kind == "chain" {
			guard = &a.chains
		}
		if !guard.claimBackground(o.ID) {
			return
		}
		defer guard.release(o.ID)
		call, end := context.WithTimeout(ctx, 10*time.Second)
		defer end()
		_ = a.cleanupOld(call, o)
	})
	return nil
}

// Only a preparation that never reached publication lacks a resource
// authority record. A retired record is proof on retry too. Do not send a
// second, owner-wide legacy lifecycle command for a managed generation.
func (a *App) unpublishedPairs(ctx context.Context, o nft.OwnerRef, rows []Row) ([]Row, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	records, e := store.Rows(ctx, a.DB, `SELECT DISTINCT a.node_id,a.generation FROM resource_authority a JOIN engine_resource r ON r.owner_kind=a.owner_kind AND r.owner_id=a.owner_id AND r.node_id=a.node_id AND r.resource_id=a.resource_id AND r.generation=a.generation WHERE a.owner_kind=? AND a.owner_id=?`, o.Kind, o.ID)
	if e != nil {
		return nil, e
	}
	type slot struct{ node, gen int64 }
	seen := map[slot]bool{}
	for _, r := range records {
		seen[slot{r.I("node_id"), r.I("generation")}] = true
	}
	var remaining []Row
	for _, r := range rows {
		if !seen[slot{r.I("node_id"), r.I("generation")}] {
			remaining = append(remaining, r)
		}
	}
	return remaining, nil
}

func (a *App) kernelDrainActive(ctx context.Context, t permission.Target) (bool, error) {
	at := millis()
	if at >= t.DrainUntil {
		return false, nil
	}
	if e := permission.Check(ctx, a.DB, t, at); e != nil {
		if errors.Is(e, wire.ErrRestricted) || errors.Is(e, wire.ErrReconcile) || errors.Is(e, sql.ErrNoRows) {
			return false, nil
		}
		return false, e
	}
	p, e := a.changeResource(ctx, t, "drain-"+t.ClosingOp, "inspect")
	if e != nil {
		return false, e
	}
	if p.Details == nil {
		return false, wire.ErrReconcile
	}
	return p.Details.Active > 0, nil
}

// A stopped handoff can have prepared the next GOST graph without
// publishing any authority rows yet. Fence those exact steps as well.
func (a *App) switchPreparation(ctx context.Context, o nft.OwnerRef) (*publication, error) {
	if o.Kind == "chain" {
		r, e := store.One(ctx, a.DB, "SELECT previous_config FROM chain_cleanup WHERE chain_id=?", o.ID)
		if errors.Is(e, sql.ErrNoRows) {
			return nil, nil
		}
		if e != nil {
			return nil, e
		}
		return loadChainPlan(r)
	}
	r, e := store.One(ctx, a.DB, "SELECT switch_config FROM forward_operation WHERE forward_id=? AND engine_op_id LIKE 'sw-%'", o.ID)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	var draft forwardDraft
	if wire.Decode([]byte(r.S("switch_config")), &draft) != nil || draft.Plan == nil {
		return nil, store.ErrConflict
	}
	return draft.Plan, nil
}

// Only a positively removed, never-published candidate can lack a meter.
// Do not use its aborted status to settle any other generation.
func settleRetirement(ctx context.Context, tx *sql.Tx, rows, raw []Row, managed bool, at int64) error {
	if !managed || len(raw) == 0 {
		return store.RetireBindings(ctx, tx, rows, false, at)
	}
	aborted := map[string]bool{}
	for _, r := range raw {
		op := r.S("op_id")
		if op == "" || r.S("binding_id") == "" {
			continue
		}
		if _, ok := aborted[op]; ok {
			continue
		}
		ok, e := exists(ctx, tx, `SELECT 1 FROM engine_operation eo WHERE op_id=? AND phase='BLOCKED' AND failure_category IN ('CLEANUP_PENDING','DEFINITE_NOT_APPLIED')
            AND NOT EXISTS (SELECT 1 FROM resource_authority a WHERE a.owner_kind=eo.owner_kind AND a.owner_id=eo.owner_id AND a.generation=eo.rev AND a.resource_id=?)`, op, r.S("resource_id"))
		if e != nil {
			return e
		}
		aborted[op] = ok
	}
	var active, canceled []Row
	for _, r := range rows {
		if aborted[r.S("op_id")] {
			canceled = append(canceled, r)
		} else {
			active = append(active, r)
		}
	}
	if e := store.RetireBindings(ctx, tx, active, false, at); e != nil {
		return e
	}
	return store.RetireBindings(ctx, tx, canceled, true, at)
}
