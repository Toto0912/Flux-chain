package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"math/bits"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func pauseForward(c *Call) Result  { return c.stopForward("pause") }
func deleteForward(c *Call) Result { return c.stopForward("remove") }
func forceForward(c *Call) Result  { return c.stopForward("detach") }
func (c *Call) stopForward(action string) Result {
	id := c.Body.I("id")
	if !c.rules.claimEdit(c.Ctx, id) {
		if action == "pause" || action == "remove" {
			return c.interruptRecovery("forward", action)
		}
		if action == "detach" && c.Admin() {
			return c.detachPending(id)
		}
		return Reply(409, "规则正在变更，请稍后重试", nil)
	}
	defer c.rules.release(id)
	f, e := c.owned("forward", id)
	if e != nil {
		return Failure(e)
	}
	if action == "pause" && (f.I("status") == 0 || f.I("status") == -2) {
		res := c.persistPause("forward", f)
		if res.Code == 0 && f.I("status") == -2 {
			return Reply(202, "已暂停，等待节点确认", nil)
		}
		return res
	}
	if action != "detach" && (f.I("status") == -3 || f.I("status") == -2) {
		if f.I("status") == -3 && (c.managed || f.S("effective_engine") == "nftables") {
			return c.interruptRecovery("forward", action)
		}
		return Fail("规则正在等待节点确认")
	}
	if action == "remove" {
		d, e := currentEnd(c.Ctx, c.DB, f)
		if e != nil {
			return Failure(e)
		}
		if !c.online(d.Entry) || d.Exit > 0 && !c.online(d.Exit) {
			return Reply(-1, "节点离线，请上线后删除或由管理员清理", Row{"forceEligible": c.Admin()})
		}
	}
	res := c.local(func(tx *sql.Tx) error {
		_, r, err := lockedForward(c.Ctx, tx, id)
		if err != nil {
			return err
		}
		if f.I("updated_time") != r.I("updated_time") || r.I("user_id") != f.I("user_id") || f.I("status") != r.I("status") {
			return store.ErrConflict
		}
		if action == "detach" {
			return c.detach(tx, r, nil)
		}
		if err = recordStop(c.Ctx, tx, "forward", id, action); err != nil {
			return err
		}
		return markStopping(c.Ctx, tx, r, action)
	})
	if res.Code != 0 {
		return res
	}
	ctx, cancel := context.WithTimeout(c.ctx, 14*time.Second)
	defer cancel()
	if err := c.processForward(ctx, id); err != nil {
		if action == "detach" {
			return OK("已从面板移除，节点清理记录已保留")
		}
		return Reply(202, "操作已受理，等待节点确认", nil)
	}
	return OK(nil)
}

// The cleanup worker can be waiting for another host. Detach only a
// previously accepted remove and retain its original token and reservations.
// Its final transaction rechecks the rule under the same row lock.
func (c *Call) detachPending(id int64) Result {
	res := c.local(func(tx *sql.Tx) error {
		_, f, e := lockedForward(c.Ctx, tx, id)
		if e != nil || f.I("status") != -3 {
			return store.ErrConflict
		}
		op, e := store.One(c.Ctx, tx, "SELECT * FROM forward_operation WHERE forward_id=? AND operation_type='remove' FOR UPDATE", id)
		if e != nil || !c.recoverableRemoval(op) {
			return store.ErrConflict
		}
		return c.detach(tx, f, nil)
	})
	if res.Code != 0 {
		return Reply(409, "清理进度已变化，请刷新后重试", nil)
	}
	return OK("已从面板移除，节点清理记录已保留")
}

func markStopping(ctx context.Context, tx *sql.Tx, f Row, kind string) error {
	d, e := currentEnd(ctx, tx, f)
	if e != nil {
		return e
	}
	if _, e = store.Insert(ctx, tx, "forward_operation", intent(d, d, f, kind)); e != nil {
		return e
	}
	status := -2
	if kind == "remove" {
		status = -3
	}
	return store.RequireOne(ctx, tx, "UPDATE forward SET status=? WHERE id=? AND status=?", status, f.I("id"), f.I("status"))
}
func affected(op Row) int64 {
	var mask int64
	for _, it := range resources(op) {
		mask |= it.Bit & op.I("remaining")
	}
	return mask
}
func settlePending(ctx context.Context, tx *sql.Tx, f, op Row, remove bool) error {
	id := op.I("forward_id")
	if remove {
		if err := retiredForward(ctx, tx, id); err != nil {
			return err
		}
		if err := forbid(ctx, tx, "仍需核实节点资源", "SELECT 1 FROM engine_resource WHERE owner_kind='forward' AND owner_id=? AND state NOT IN ('RETIRED','REMOVED')", id); err != nil {
			return err
		}
		if _, e := tx.ExecContext(ctx, "DELETE FROM tunnel_sync WHERE forward_id=?", id); e != nil {
			return e
		}
		if f != nil {
			if e := store.RequireOne(ctx, tx, "DELETE FROM forward WHERE id=? AND status IN (-2,-3)", id); e != nil {
				return e
			}
		}
	} else {
		if e := store.RequireOne(ctx, tx, "UPDATE forward SET status=0,updated_time=? WHERE id=? AND status=-2", millis(), id); e != nil {
			return e
		}
	}
	if err := releaseGost(ctx, tx, id); err != nil {
		return err
	}
	if e := cancelSwitch(ctx, tx, "forward", id); e != nil {
		return e
	}
	if e := control.OwnerChanged(ctx, tx, "forward", id); e != nil {
		return e
	}
	return store.RequireOne(ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND token=?", id, op.S("token"))
}

// Keep part of the parent deadline for persisting receipts. If one connected
// peer stops replying, later services (including other nodes) still get a turn.
// Bound the divisor so long chains make progress in successive rounds.
func cleanupStep(ctx context.Context, remaining int) (context.Context, context.CancelFunc) {
	limit := 10 * time.Second
	if end, ok := ctx.Deadline(); ok {
		left := time.Until(end)
		limit = min(limit, left/time.Duration(min(4, max(2, remaining+1))))
	}
	return context.WithTimeout(ctx, limit)
}

// Only a confirmed receipt can clear its bit on the same operation.
func (a *App) cleanServices(ctx context.Context, op Row, remove bool) error {
	mask := affected(op)
	left := bits.OnesCount64(uint64(mask))
	for _, it := range resources(op) {
		if mask&it.Bit == 0 {
			continue
		}
		step, done := cleanupStep(ctx, left)
		left--
		var err error
		switch {
		case !remove && it.Chain:
		case !remove:
			err = a.pauseAt(step, it.Node, it.Name)
		case it.Chain:
			err = a.deleteChain(step, it.Node, it.Name)
		default:
			err = a.deleteAt(step, it.Node, false, it.Name)
		}
		done()
		if err != nil {
			continue
		}
		mask &^= it.Bit
		if e := store.RequireOne(ctx, a.DB, "UPDATE forward_operation SET remaining=? WHERE forward_id=? AND token=? AND operation_type=?", mask, op.I("forward_id"), op.S("token"), op.S("operation_type")); e != nil {
			return e
		}
	}
	if mask != 0 {
		return reject("节点离线或服务操作待核实")
	}
	return nil
}

func (a *App) processForward(ctx context.Context, id int64) (err error) {
	defer func() {
		if err == nil {
			a.reasons.Delete(id)
		} else {
			a.reasons.Store(id, explain(err))
		}
	}()
	f, e := store.One(ctx, a.DB, "SELECT * FROM forward WHERE id=?", id)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	op, e := store.One(ctx, a.DB, "SELECT * FROM forward_operation WHERE forward_id=?", id)
	if errors.Is(e, sql.ErrNoRows) && f.I("status") == -2 {
		e = a.DB.Tx(ctx, func(tx *sql.Tx) error {
			_, r, e := lockedForward(ctx, tx, id)
			if e != nil {
				return e
			}
			if r.I("status") != -2 {
				return store.ErrConflict
			}
			return markStopping(ctx, tx, r, "pause")
		})
		if e == nil {
			op, e = store.One(ctx, a.DB, "SELECT * FROM forward_operation WHERE forward_id=?", id)
		}
	}
	if e != nil {
		return e
	}
	remove := f == nil || op.S("operation_type") == "remove"
	if !remove && f.I("status") == -2 && op.S("operation_type") != "pause" {
		// A quota stop wins over a deployment. Both possible listeners must
		// be checked again even when some previous work was acknowledged.
		if e = store.RequireOne(ctx, a.DB, "UPDATE forward_operation SET operation_type='pause',remaining=-1 WHERE forward_id=? AND token=? AND operation_type=?", id, op.S("token"), op.S("operation_type")); e != nil {
			return e
		}
		op["operation_type"] = "pause"
		op["remaining"] = -1
	}
	nftOwned := f.S("effective_engine") == "nftables" || f.S("forward_engine") == "nftables" || op.S("engine_op_id") != ""
	if !nftOwned && !(a.managed && op.S("operation_type") == "deploy") {
		nftOwned, e = exists(ctx, a.DB, "SELECT 1 FROM engine_resource WHERE owner_kind='forward' AND owner_id=? AND state NOT IN ('RETIRED','REMOVED')", id)
		if e != nil {
			return e
		}
	}
	if nftOwned {
		if a.pendingNFT == nil {
			return reject("等待核实转发引擎")
		}
		if e = a.pendingNFT(ctx, f, op); e != nil {
			return e
		}
		if !remove && f.I("status") != -2 {
			return nil
		}
	}
	if !remove && f.I("status") == -3 && op.S("operation_type") == "deploy" {
		var draft forwardDraft
		if wire.Decode([]byte(op.S("switch_config")), &draft) != nil || draft.Target == nil {
			return reject("变更记录待核实")
		}
		prev, err := loadSpec(ctx, a.DB, f, nil, false)
		if err != nil {
			return err
		}
		draft.Target["user_id"] = f.I("user_id")
		draft.Target["id"] = id
		next, err := loadSpec(ctx, a.DB, draft.Target, prev.Owner, false)
		if err != nil {
			return err
		}
		if draft.Plan != nil {
			prev.Rule["status"] = draft.PreviousStatus
			return a.runPublication(ctx, deployment{Old: prev, Next: next, Plan: draft.Plan, Impact: draft.Impact, Mode: draft.Mode, PreviousStatus: draft.PreviousStatus, Token: op.S("token")})
		}
		if prev.name() != op.S("old_name") || next.name() != op.S("new_name") {
			return store.ErrConflict
		}
		return a.undoGost(ctx, deployment{Old: prev, Next: next, Mode: draft.Mode, PreviousStatus: draft.PreviousStatus, Token: op.S("token")})
	}
	if !remove && f.I("status") != -2 {
		return store.ErrConflict
	}
	if !nftOwned {
		if f == nil && a.managed {
			if e = a.finishRetirements(ctx, op); e != nil {
				return e
			}
		}
		var handled bool
		if a.managed {
			var draft forwardDraft
			if cfg := op.S("switch_config"); cfg != "" {
				if wire.Decode([]byte(cfg), &draft) != nil || draft.Plan != nil && draft.Plan.Op != op.S("token") {
					return store.ErrConflict
				}
			}
			handled, e = a.stopPublished(ctx, wire.Owner{OwnerKind: "forward", OwnerID: id}, remove, op.S("token"), draft.Plan)
			// A crash can occur after the final durable retirement but before
			// settlePending. Never delete by legacy service name in that case.
			if e == nil && remove && !handled {
				ref, err := permission.RemovalReferences(ctx, a.DB, wire.Owner{OwnerKind: "forward", OwnerID: id})
				if err != nil {
					return err
				}
				if ref.Token != op.S("token") {
					return store.ErrConflict
				}
				handled = len(ref.Members) > 0
				if !handled {
					managed, err := exists(ctx, a.DB, "SELECT 1 FROM meter_stream WHERE owner_kind='forward' AND owner_id=? LIMIT 1", id)
					if err != nil {
						return err
					}
					if managed {
						return wire.ErrReconcile
					}
				}
			}
		}
		if e == nil && !handled {
			e = a.cleanServices(ctx, op, remove || op.S("switch_config") != "")
		}
	}
	if e != nil {
		return e
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if f != nil {
			_, r, e := lockedForward(ctx, tx, id)
			if e != nil {
				return e
			}
			if r.I("status") != f.I("status") {
				return store.ErrConflict
			}
		}
		return settlePending(ctx, tx, f, op, remove)
	})
}

// Token-bounded work is per rule. Slow RPCs do not hold the database lock,
// the configuration permit or a lease renewal worker.
func dispatch(ctx context.Context, rows []Row, workers int, fn func(context.Context, Row)) {
	var wg sync.WaitGroup
	queue := make(chan Row, len(rows))
	for _, r := range rows {
		queue <- r
	}
	close(queue)
	for i := 0; i < min(workers, len(rows)); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for row := range queue {
				if ctx.Err() != nil {
					return
				}
				fn(ctx, row)
			}
		}()
	}
	wg.Wait()
}
func (a *App) pendingForwards(ctx context.Context) error {
	rows, e := store.Rows(ctx, a.DB, `SELECT forward_id AS id FROM forward_operation UNION SELECT id FROM forward WHERE status=-2`)
	if e != nil {
		return e
	}
	dispatch(ctx, rows, 6, func(ctx context.Context, r Row) {
		id := r.I("id")
		if !a.rules.claim(id) {
			return
		}
		defer a.rules.release(id)
		rpc, cancel := context.WithTimeout(ctx, 12*time.Second)
		defer cancel()
		_ = a.processForward(rpc, id)
	})
	return nil
}
func (a *App) startForward() {
	a.worker("forward-drain", time.Second, a.pollDrains)
	a.worker("forward-cleanup", time.Second, a.pendingForwards)
	a.worker("forward-inventory", time.Second, a.repairForwards)
}
