package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// A cutover republishes the original configuration with a new revision.
// Only a switch matching the frozen deployment can survive that change.
// Expose the old task as history without changing the live operation.
func (a *App) switchView(t *engine.Transition, kind string, f Row, names map[int64]string) Row {
	if f == nil || t.Owner.Kind != kind || t.Owner.ID != f.I("id") {
		return nil
	}
	history := false
	if t.Finished {
		desired := f.I("desired_rev")
		history = t.Phase == "SUCCEEDED" && t.Target == f.S("effective_engine") &&
			t.Revision <= desired && a.Control.OriginalDeployment(groupKey(kind, t.Owner.ID), t.Target, t.Revision, t.Started)
		if !history && t.Revision != desired {
			return nil
		}
	}
	v := t.View(names, f.I("status"))
	if history {
		v["historical"] = true
	}
	return v
}

func (a *App) engineList(c *Call, kind string, rows []Row) error {
	if err := a.leaseList(c, kind, rows); err != nil {
		return err
	}
	names := map[int64]string{}
	for chunk := range slices.Chunk(rows, 400) {
		idx := map[int64]Row{}
		args := []any{kind}
		for _, f := range chunk {
			id := f.I("id")
			idx[id] = f
			args = append(args, id)
		}
		filter := "owner_kind=? AND owner_id IN (" + strings.Repeat("?,", len(chunk)-1) + "?)"
		latest, e := c.Rows(`SELECT o.owner_id,o.rev,o.op_id,o.phase,o.operation_kind,o.failure_category FROM engine_operation o JOIN (
 SELECT owner_id,MAX(rev) rev FROM engine_operation WHERE `+filter+` GROUP BY owner_id) ids ON o.owner_id=ids.owner_id AND o.rev=ids.rev WHERE o.owner_kind=?`, append(args, kind)...)
		if e != nil {
			return e
		}
		for _, r := range latest {
			f := idx[r.I("owner_id")]
			f["engine_operation_id"], f["engine_operation_phase"] = r.S("op_id"), r.S("phase")
			f["engine_failure_category"] = r["failure_category"]
			if r.S("operation_kind") == engine.AutoRecover && r.I("rev") == f.I("desired_rev") && r.I("rev") > f.I("confirmed_rev") && (f.I("status") == 1 || f.I("status") == -3) && !slices.Contains([]string{"DONE", "BLOCKED", "FAILED", "ROLLED_BACK", "CONFIRMED"}, r.S("phase")) {
				f["nft_lease_issue"] = "RECOVERING"
			}
		}
		tasks, e := c.Rows("SELECT * FROM engine_switch WHERE "+filter, args...)
		if e != nil {
			return e
		}
		if len(tasks) != 0 && len(names) == 0 {
			ns, err := c.Rows("SELECT id,name FROM node")
			if err != nil {
				return err
			}
			for _, n := range ns {
				names[n.I("id")] = n.S("name")
			}
		}
		for _, row := range tasks {
			t, e := engine.TransitionRow(row)
			if e != nil {
				return e
			}
			f := idx[t.Owner.ID]
			view := a.switchView(t, kind, f, names)
			if view == nil {
				continue
			}
			if !c.Admin() {
				memberSwitchView(view)
			}
			f["switch_task"] = view
			if !t.Finished {
				delete(f, "nft_lease_issue")
			}
		}
	}
	return nil
}

type opView struct {
	op, f     Row
	owner     nft.OwnerRef
	active    bool
	retry     *engine.Job
	retryHint string
}

func (c *Call) operation() (opView, error) {
	var v opView
	ids := c.Query["operationId"]
	if len(ids) != 1 || ids[0] == "" || len(ids[0]) > 64 {
		return v, store.ErrConflict
	}
	op, e := c.One("SELECT * FROM engine_operation WHERE op_id=?", ids[0])
	if e != nil {
		return v, e
	}
	v.op = op
	v.owner = nft.OwnerRef{Kind: op.S("owner_kind"), ID: op.I("owner_id")}
	table := "forward"
	if v.owner.Kind == "chain" && c.Admin() {
		table = "forward_chain"
	} else if v.owner.Kind != "forward" {
		return v, store.ErrConflict
	}
	f, e := c.owned(table, v.owner.ID)
	if e != nil {
		return v, e
	}
	if !c.Admin() {
		s, err := loadSpec(c.Ctx, c.DB, f, nil, false)
		if err != nil || s.Grant == nil || s.Grant.I("status") != 1 {
			return v, store.ErrConflict
		}
	}
	v.f = f
	newer, e := exists(c.Ctx, c.DB, "SELECT 1 FROM engine_operation WHERE owner_kind=? AND owner_id=? AND rev>?", v.owner.Kind, v.owner.ID, op.I("rev"))
	v.active = !newer && e == nil
	if j := c.failedForward(v); j != nil {
		// A rejected tunnel change must go through a fresh handoff review.
		// An unconfirmed deployment still needs its original readback.
		if j.Next.I("tunnel_id") != f.I("tunnel_id") {
			v.retryHint = "请重新编辑转发规则并确认隧道交接。"
		} else {
			v.retry = j
		}
	}
	return v, e
}

func (c *Call) failedForward(v opView) *engine.Job {
	if !v.active || v.owner.Kind != "forward" || v.op.S("phase") != "FAILED" || v.op.S("failure_category") != "DEFINITE_NOT_APPLIED" {
		return nil
	}
	j, e := engine.ReadJob(v.op)
	if e != nil || j.Mode != "edit" || j.FromGost || v.f.S("effective_engine") != "nftables" || v.f.I("confirmed_rev") != j.Previous || v.f.I("desired_rev") != j.Previous || v.f.I("status") != j.PreviousStatus {
		return nil
	}
	var old Row
	if wire.Decode([]byte(v.op.S("old_plan")), &old) != nil || !sameRule(v.f, old) || old.S("name") != v.f.S("name") || old.I("updated_time") != v.f.I("updated_time") || old.I("user_id") != v.f.I("user_id") {
		return nil
	}
	if c.managed {
		if !c.recoveredEdit(j, v.f.I("policy_epoch")) {
			return nil
		}
	} else if v.f.I("policy_epoch") != j.PreviousEpoch {
		return nil
	}
	return j
}

// Rejection keeps the deployment but advances its policy epoch. Match the
// readback of this specific repair, never just any later permission. The
// edit path rechecks the current intent and eligibility under the rule lock.
func (c *Call) recoveredEdit(j *engine.Job, epoch int64) bool {
	if epoch <= j.Epoch {
		return false
	}
	o := ownerOf(j)
	it, e := permission.ReadIntent(c.Ctx, c.DB, o)
	if e != nil || it.S("scope_ref") != "" || it.I("policy_epoch") != epoch {
		return false
	}
	if j.PreviousStatus == 0 {
		// A paused rule has no grant to reissue. Only the fence allocated
		// immediately after the rejected edit can describe that same pause.
		return it.S("intent") == permission.Paused && epoch == j.Epoch+1
	}
	if j.PreviousStatus != 1 || it.S("intent") != permission.Enabled {
		return false
	}
	ts, e := permission.Targets(c.Ctx, c.DB, o)
	if e != nil {
		return false
	}
	current := ts[:0]
	for _, t := range ts {
		if t.Purpose == "drain" {
			continue
		}
		if t.Purpose != "current" || t.Scope.Object.Generation != j.Previous || t.Scope.PolicyEpoch != epoch || t.OpID != control.RestoreID(t.Scope, j.Op) {
			return false
		}
		current = append(current, t)
	}
	if len(current) == 0 {
		return false
	}
	ok, e := permission.Confirmed(c.Ctx, c.DB, current, millis(), false)
	return e == nil && ok
}

func (v opView) actions(admin bool) []string {
	actions := []string{}
	if !v.active {
		return actions
	}
	if v.op.S("phase") == "APPLY_UNCONFIRMED" && v.f.I("desired_rev") == v.op.I("rev") && v.f.I("policy_epoch") == v.op.I("policy_epoch") || v.retry != nil {
		actions = append(actions, "retry")
	}
	if admin && v.op.S("phase") == "CONFIRMED" && v.f.S("effective_engine") == "nftables" && v.f.I("desired_rev") == v.op.I("rev") && v.f.I("confirmed_rev") == v.op.I("rev") && v.f.I("status") >= 0 {
		actions = append(actions, "rollback")
	}
	return actions
}

func operationStatus(c *Call) Result {
	v, e := c.operation()
	if e != nil {
		return Reply(403, "无法取得该次部署明细，请查看当前引擎进度", nil)
	}
	op := v.op
	nodes, e := c.Rows("SELECT t.node_id,n.name AS node_name,t.actual_digest,t.phase,t.ack,t.retry_count,t.error,t.updated_at FROM engine_operation_node t LEFT JOIN node n ON t.node_id=n.id WHERE t.op_id=? ORDER BY t.node_id", op.S("op_id"))
	if e != nil {
		return Failure(e)
	}
	for _, r := range nodes {
		r["ack"] = r.Bool("ack")
	}
	if !c.Admin() {
		op = op.Copy()
		delete(op, "error")
		for i, node := range nodes {
			nodes[i] = copyFields(node, "node_name", "phase", "ack", "retry_count", "updated_at")
		}
	}
	fields := "forward_engine"
	if v.owner.Kind == "chain" {
		fields = "chain_engine"
	}
	detail := copyFields(op, "op_id", "owner_kind", "owner_id", "rev", "expected_rev", "operation_kind", "phase", "failure_category", "attempt_count", "error", "retry_at", "updated_at").View()
	if v.retryHint != "" {
		detail["retryHint"] = v.retryHint
	}
	result := Row{"operation": detail,
		"nodes": views(nodes), "desiredEngine": v.f.S(fields), "effectiveEngine": v.f.S("effective_engine"), "failureCategory": op["failure_category"], "attemptCount": op.I("attempt_count"), "nextRetryAt": op.I("retry_at"), "availableActions": v.actions(c.Admin())}
	task, e := c.One("SELECT * FROM engine_switch WHERE owner_kind=? AND owner_id=?", v.owner.Kind, v.owner.ID)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return Failure(e)
	}
	if task != nil {
		t, err := engine.TransitionRow(task)
		if err != nil {
			return Failure(err)
		}
		names := map[int64]string{}
		ns, err := c.Rows("SELECT id,name FROM node")
		if err != nil {
			return Failure(err)
		}
		for _, n := range ns {
			names[n.I("id")] = n.S("name")
		}
		if view := c.switchView(t, v.owner.Kind, v.f, names); view != nil {
			if !c.Admin() {
				memberSwitchView(view)
			}
			result["switchTask"] = view
			if !t.Finished {
				result["desiredEngine"] = t.Target
				result["availableActions"] = []string{}
				delete(detail, "retryHint")
			}
		}
	}
	if c.Admin() && slices.Equal(c.Query["includeCommands"], []string{"true"}) {
		rows, err := c.Rows("SELECT command_id,node_id,action,step_id,phase,attempt_count,expected_digest,actual_digest,failure_code,failure_category,updated_at FROM engine_operation_command WHERE op_id=? ORDER BY updated_at,command_id", op.S("op_id"))
		if err != nil {
			return Failure(err)
		}
		result["commands"] = views(rows)
	}
	return OK(result)
}

func operationChange(action string) Handler {
	return func(c *Call) Result {
		v, e := c.operation()
		if e != nil {
			return Reply(403, "无权访问该操作", nil)
		}
		rev := v.op.I("rev")
		if ver := c.Query["expectedRevision"]; len(ver) > 0 && (len(ver) != 1 || ver[0] != strconv.FormatInt(rev, 10)) {
			return Reply(409, "部署版本已变化，请刷新后重试", nil)
		}
		// v1 authorizes the operation first. An owner may inspect their
		// own status but only administrators can roll a rule back.
		if action == "rollback" && !c.Admin() {
			return Reply(409, "仅管理员可将当前已确认版本迁回 GOST", nil)
		}
		if !slices.Contains(v.actions(c.Admin()), action) {
			if action == "retry" && v.retryHint != "" {
				return Reply(409, v.retryHint, nil)
			}
			return Reply(409, "操作状态或规则已改变，请刷新后重试", nil)
		}
		if action == "rollback" {
			return c.toGost(c.Ctx, v.owner, rev)
		}
		key := fmt.Sprint("retry/", v.owner.Kind, "/", v.owner.ID)
		locks := &c.rules
		if v.owner.Kind == "chain" {
			locks = &c.chains
		}
		if !locks.claimEdit(c.Ctx, v.owner.ID) {
			return Reply(409, "规则正在变更", nil)
		}
		c.editGuard = locks
		defer func() {
			if c.editGuard != nil {
				locks.release(v.owner.ID)
			}
		}()
		if at, ok := c.cooldowns.Load(key); ok && time.Since(at.(time.Time)) < 5*time.Second {
			return Reply(429, "请在上次重试 5 秒后再操作", nil)
		}
		c.cooldowns.Store(key, time.Now())
		v, e = c.operation()
		if e != nil || !slices.Contains(v.actions(c.Admin()), action) {
			return Reply(409, "规则已变化，请刷新", nil)
		}
		if j := v.retry; j != nil {
			next := forwardFields(j.Next)
			next["id"], next["user_id"] = j.Owner.ID, v.f.I("user_id")
			// Only the verified, same-tunnel plan can reach this point.
			review, err := c.previewForward(v.f, next)
			if err != nil {
				return Failure(err)
			}
			c.Body = Row{"expectedVersion": forwardEditVersion(v.f), "impactStamp": review.Impact.Stamp}
			return c.registerForward(c, "edit", "", v.f, next)
		}
		if e = store.RequireOne(c.Ctx, c.DB, "UPDATE engine_operation SET retry_at=0 WHERE op_id=? AND phase='APPLY_UNCONFIRMED' AND rev=?", v.op.S("op_id"), rev); e != nil {
			return Failure(e)
		}
		ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
		defer cancel()
		if e = c.resumePublish(ctx, v.f, v.owner.Kind); e != nil {
			return Reply(202, "节点状态等待核实。"+nftMessage(e), nil)
		}
		return OK(nil)
	}
}
