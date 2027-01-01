package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type deployment struct {
	Plan           *publication
	Impact         *decision.Handoff
	Old, Next      forwardSpec
	Mode, Token    string
	PreviousStatus int64
}
type forwardDraft struct {
	Plan           *publication      `json:"publication,omitempty"`
	Impact         *decision.Handoff `json:"impact,omitempty"`
	Mode           string            `json:"mode"`
	PreviousStatus int64             `json:"previousStatus"`
	Target         Row               `json:"target"`
}

func (d deployment) id() int64 { return d.Next.Rule.I("id") }
func (d deployment) pausedGostEdit() bool {
	return d.Mode == "edit" && d.PreviousStatus == 0 && d.Old.Rule.S("effective_engine") == "gost"
}
func (d deployment) draft() string {
	raw, _ := json.Marshal(forwardDraft{d.Plan, d.Impact, d.Mode, d.PreviousStatus, forwardFields(d.Next.Rule)})
	return string(raw)
}
func createForward(c *Call) Result { return c.changeForward("create", "") }
func editForward(c *Call) Result   { return c.changeForward("edit", "") }
func resumeForward(c *Call) Result { return c.changeForward("resume", "") }
func (c *Call) changeForward(mode, gen string) Result {
	if mode == "create" {
		if r := c.startCreate("forward"); r != nil {
			return *r
		}
	}
	id := c.Body.I("id")
	var old Row
	if mode != "create" {
		if id <= 0 {
			return Fail("请选择转发规则")
		}
		if !c.rules.claimEdit(c.Ctx, id) {
			return Reply(409, "规则正在变更，请稍后重试", nil)
		}
		c.editGuard = &c.rules
		defer func() {
			if c.editGuard != nil {
				c.editGuard.release(id)
			}
		}()
		var err error
		old, err = c.owned("forward", id)
		if err != nil {
			return Failure(err)
		}
		if mode == "rollback" {
			if c.Body.I("expectedRevision") != old.I("desired_rev") {
				return Reply(409, "规则版本已变化", nil)
			}
			if old.S("effective_engine") != "nftables" {
				return Reply(409, "规则当前未使用 nftables", nil)
			}
		}
		if mode == "repair" && (old.I("updated_time") != c.Body.I("inventoryCheck") || old.S("effective_engine") != "gost") {
			return Fail("规则状态已变化")
		}
		if mode == "resume" && old.I("status") == 1 {
			return OK("服务已运行")
		}
		if mode == "resume" && old.I("status") == -1 {
			return Fail("请编辑异常规则并重新部署")
		}
		status := old.I("status")
		if err = c.checkForwardEdit(mode, old); err != nil {
			return Failure(err)
		}
		pausedEdit := mode == "edit" && status == 0 && (old.S("effective_engine") == "nftables" || c.managed && old.S("effective_engine") == "gost")
		if !allowedStatus(mode, status) && !pausedEdit && !(mode == "rollback" && (status == 0 || status == 1)) {
			return Fail("当前状态不能执行此操作，请先确认规则状态")
		}
	} else {
		id = 0
	}
	var target Row
	var err error
	if mode == "edit" || mode == "create" {
		target, err = c.forwardProposal(old)
		if err != nil {
			return Failure(err)
		}
	} else {
		target = forwardFields(old)
		if mode == "rollback" {
			target["forward_engine"] = "gost"
			target["nft_target_family"] = nil
		}
	}
	if mode == "create" {
		if c.Body["retryOf"] != nil && (!c.managed || target.S("forward_engine") != "gost") {
			return Failure(store.ErrConflict)
		}
		c.identifyCreate(target)
		target["user_id"] = c.Actor.ID
	} else {
		target["user_id"] = old.I("user_id")
		target["id"] = id
	}
	if c.Body.Bool("preview") {
		if mode != "edit" {
			return Fail("仅支持预览编辑")
		}
		review, err := c.previewForward(old, target)
		if err != nil {
			return Failure(err)
		}
		return OK(review)
	}
	if target.S("forward_engine") == "nftables" {
		if c.nftChange == nil {
			return Fail("nftables 暂未就绪")
		}
		return c.nftChange(c, mode, gen, old, target)
	}
	d, result := c.registerGost(mode, gen, old, target, nil)
	if result.Code != 0 || d.Token == "" {
		return result
	}
	if mode == "create" {
		defer c.rules.release(d.id())
	}
	if old.S("effective_engine") == "nftables" {
		return c.runSwitch("forward", d.id())
	}
	if d.Plan != nil {
		return c.publishForward(d)
	}
	return c.applyGost(d)
}

// Reuse all normal admission, billing, reservation and publication checks on
// every attempt. The caller owns the rule claim only after a successful commit.
func (c *Call) registerGost(mode, gen string, old, target Row, previous *declinedForward) (deployment, Result) {
	id := old.I("id")
	toGost := old.S("effective_engine") == "nftables"
	d := deployment{Mode: mode, PreviousStatus: old.I("status")}
	claimed := false
	var portRefusal fault
	result := c.local(func(tx *sql.Tx) error {
		if previous != nil {
			// Only a fresh, internal request may take over. Both the old
			// cleanup and its link to this ID roll back on any staging error.
			if err := previous.remove(c.Ctx, tx, c.creation.request); err != nil {
				return err
			}
		}
		if found, e := c.claimCreate(tx); found || e != nil {
			if previous != nil && found {
				return store.ErrConflict
			}
			return e
		}

		var manual *createResult
		if mode == "create" && previous == nil && c.Body["retryOf"] != nil {
			var err error
			manual, err = c.claimCleared(tx)
			if err != nil {
				return err
			}
		}
		l, e := billing.Lock(c.Ctx, tx, target.I("user_id"))
		if e != nil {
			return e
		}
		if old != nil {
			current, err := store.One(c.Ctx, tx, "SELECT * FROM forward WHERE id=? FOR UPDATE", id)
			if err != nil {
				return err
			}
			if err = c.checkForwardEdit(mode, current); err != nil {
				return err
			}
			if current.I("user_id") != l.Owner.I("id") || current.I("updated_time") != old.I("updated_time") || current.I("status") != d.PreviousStatus || current.I("desired_rev") != old.I("desired_rev") {
				return store.ErrConflict
			}
			old = current
			if err = c.takeReplacement(tx, wire.Owner{OwnerKind: "forward", OwnerID: id}); err != nil {
				return err
			}
			if err = forbid(c.Ctx, tx, "当前规则尚有未确认操作", "SELECT 1 FROM forward_operation WHERE forward_id=?", id); err != nil {
				return err
			}
			if gen != "" {
				if _, err = store.One(c.Ctx, tx, "SELECT generation FROM tunnel_sync WHERE forward_id=? AND tunnel_id=? AND generation=?", id, old.I("tunnel_id"), gen); err != nil {
					return store.ErrConflict
				}
			}
			d.Old, e = loadSpec(c.Ctx, tx, old, l.Owner, true)
			if e != nil {
				return e
			}
		}
		target["user_name"] = l.Owner.S("user")
		target["effective_engine"] = "gost"
		s, e := loadSpec(c.Ctx, tx, target, l.Owner, true)
		if e != nil {
			return e
		}
		if err := settleSpec(l, s); err != nil {
			return err
		}
		if e = c.preconditions(c.Ctx, tx, s, old, mode); e != nil {
			return e
		}
		if c.managed && mode == "resume" && old.S("effective_engine") == "gost" {
			// An older panel may have missed cleanup after the switch.
			if err := releaseSwitchedPorts(c.Ctx, tx, nft.OwnerRef{Kind: "forward", ID: id}); err != nil {
				return err
			}
		}
		var avoid occupied
		if mode == "create" && c.managed {
			avoid, e = c.creationExclusions(s, manual, previous)
			if e != nil {
				return e
			}
		}
		if e = s.allocateAvoiding(c.Ctx, tx, old, avoid); e != nil {
			// Only a port validation refusal after claimCreate, before staging.
			// The transaction rolls back the reservation, so its ID is unused.
			errors.As(e, &portRefusal)
			return e
		}
		if mode == "edit" {
			d.Impact, e = c.confirmHandoff(tx, d.Old, s)
			if e != nil {
				return e
			}
		}
		now := millis()
		if old != nil && mode == "edit" && old.I("status") >= 0 && sameRule(old, target) && old.S("effective_engine") == "gost" {
			if target.S("name") == old.S("name") {
				return nil
			}
			return store.Update(c.Ctx, tx, "forward", Row{"name": target.S("name"), "updated_time": now}, "id=? AND status=?", id, d.PreviousStatus)
		}
		if old == nil {
			target["created_time"] = now
			target["updated_time"] = now
			target["status"] = -3
			id, e = c.stageRule(tx, "forward", target)
			if e != nil {
				return e
			}
			if !c.rules.claim(id) {
				return store.ErrConflict
			}
			claimed = true
			target["id"] = id
			d.Old = s
		} else {
			if e = store.RequireOne(c.Ctx, tx, "UPDATE forward SET status=-3 WHERE id=? AND status=? AND desired_rev=?", id, d.PreviousStatus, old.I("desired_rev")); e != nil {
				return e
			}
		}
		d.Next = s
		op := intent(d.Old.end(), s.end(), target, "deploy")
		d.Token = op.S("token")
		if c.managed {
			if e = c.planForward(c.Ctx, tx, &d); e != nil {
				return e
			}
			if mode == "create" && c.creation != nil {
				if previous != nil && !previous.sameSites(d.Plan) {
					return store.ErrConflict
				}
				d.Plan.CreateRequest = c.creation.request
			}
		}
		if toGost {
			op["engine_op_id"], e = c.newGostSwitch(tx, "forward", old, target)
			if e != nil {
				return e
			}
		}
		if toGost && d.Plan != nil {
			d.Plan.Switch = op.S("engine_op_id")
		}
		op["switch_config"] = d.draft()
		if _, e = store.Insert(c.Ctx, tx, "forward_operation", op); e != nil {
			return e
		}
		d.Token = op.S("token")
		if e = reserveGost(c.Ctx, tx, s, d.Token, "GOST_PENDING"); e != nil {
			return e
		}
		if e = d.Plan.declare(c.Ctx, tx, mode, wire.Owner{OwnerKind: "forward", OwnerID: id}); e != nil {
			return e
		}
		var rev int64
		if d.Plan != nil {
			rev = d.Plan.Revision
		}
		return c.finishCreate(tx, target, d.Token, rev, s.Grant.I("id"), false)
	})
	if claimed && result.Code != 0 {
		c.rules.release(id)
	}
	if prev := c.reusing(); previous == nil && prev != nil {
		return deployment{}, *prev
	}
	if mode == "create" && c.creation != nil && result.Code == -1 && portRefusal != "" {
		result.Data = Row{"requestId": c.creation.request, "phase": "NOT_ACCEPTED"}
	}
	if d.Impact != nil && d.Impact.Stamp != c.Body.S("handoffStamp") {
		return deployment{}, changedImpact(d.Impact)
	}
	return d, result
}

func (a *App) validChange(ctx context.Context, d deployment, s forwardSpec) bool {
	exists, err := exists(ctx, a.DB, `SELECT 1 FROM forward f JOIN forward_operation o ON o.forward_id=f.id WHERE f.id=? AND f.status=-3 AND o.token=? AND o.operation_type='deploy'`, d.id(), d.Token)
	if err != nil || !exists {
		return false
	}
	current, e := loadSpec(ctx, a.DB, s.Rule, nil, false)
	return e == nil && current.end() == s.end() && allowed(current, millis()) && current.Grant.S("speed_id") == s.Grant.S("speed_id")
}
func (a *App) finishGost(ctx context.Context, d deployment, s forwardSpec, state int64) error {
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		l, r, e := lockedForward(ctx, tx, d.id())
		if e != nil {
			return e
		}
		if r.I("status") != -3 || r.I("user_id") != s.Rule.I("user_id") || r.I("desired_rev") != d.Old.Rule.I("desired_rev") || r.I("policy_epoch") != d.Old.Rule.I("policy_epoch") {
			return store.ErrConflict
		}
		data := forwardFields(s.Rule)
		if state == 1 {
			fresh, e := loadSpec(ctx, tx, s.Rule, l.Owner, true)
			if e != nil {
				return e
			}
			if e = settleSpec(l, fresh); e != nil {
				return e
			}
			if !allowed(fresh, millis()) || fresh.end() != s.end() || fresh.Grant.S("speed_id") != s.Grant.S("speed_id") {
				return store.ErrConflict
			}
			if d.Mode == "create" || s.Tunnel.I("id") != d.Old.Tunnel.I("id") {
				if e = fresh.capacity(ctx, tx, d.Mode == "create"); e != nil {
					return e
				}
			}
		}
		if d.Plan != nil && state == 0 {
			if d.Plan.Transition != "editPaused" || d.Plan.Switch == "" && !d.pausedGostEdit() {
				return store.ErrConflict
			}
			if d.pausedGostEdit() {
				if e = retiredForward(ctx, tx, d.id()); e != nil {
					return e
				}
			}
			data["desired_rev"] = d.Plan.Revision
		} else if d.Plan != nil {
			if e = d.Plan.commit(ctx, tx, millis(), a.publicationMode()); e != nil {
				return e
			}
			data["confirmed_rev"] = d.Plan.Revision
			data["desired_rev"] = d.Plan.Revision
		}
		data["effective_engine"] = "gost"
		data["updated_time"] = max(millis(), r.I("updated_time")+1)
		data["status"] = state
		data["user_name"] = l.Owner.S("user")
		if err := store.RequireOne(ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND token=? AND operation_type='deploy'", d.id(), d.Token); err != nil {
			return err
		}
		if err := releaseGost(ctx, tx, d.id()); err != nil {
			return err
		}
		if state == 1 && d.Mode != "sync" {
			if _, err := tx.ExecContext(ctx, "DELETE FROM tunnel_sync WHERE forward_id=?", d.id()); err != nil {
				return err
			}
		}
		if d.Old.Rule.S("effective_engine") == "nftables" {
			if err := finishToGost(ctx, tx, "forward", r, d.Plan); err != nil {
				return err
			}
		}
		return store.Update(ctx, tx, "forward", data, "id=? AND status=-3", d.id())
	})
}
func (a *App) deployGost(ctx context.Context, d deployment) error {
	s := d.Next
	if !a.validChange(ctx, d, s) {
		return store.ErrConflict
	}
	switch {
	case d.Mode == "create":
		return a.writeGost(ctx, s, true)
	case d.Mode == "resume":
		e := a.resumeGost(ctx, s)
		if e == nil {
			return nil
		}
		if !wire.Missing(e) {
			return e
		}
	case d.Mode == "repair" || d.PreviousStatus == -1:
	case d.Old.end() == s.end():
		e := a.writeGost(ctx, s, false)
		if !wire.Missing(e) {
			return e
		}
	}
	if err := a.dropEnd(ctx, d.Old.end(), false); err != nil {
		return err
	}
	if !a.validChange(ctx, d, s) {
		return store.ErrConflict
	}
	return a.writeGost(ctx, s, true)
}
func (a *App) applyGost(d deployment) Result {
	ctx, cancel := context.WithTimeout(a.ctx, 19*time.Second)
	defer cancel()
	err := a.deployGost(ctx, d)
	if err == nil {
		if e := a.finishGost(ctx, d, d.Next, 1); e == nil {
			a.reasons.Delete(d.id())
			return OK(nil)
		} else {
			// A lost commit acknowledgement is resolved by token and current data.
			if r, e := store.One(ctx, a.DB, "SELECT * FROM forward WHERE id=?", d.id()); e == nil && r.I("status") == 1 && sameRule(r, d.Next.Rule) {
				return OK(nil)
			}
			err = e
		}
	}
	a.reasons.Store(d.id(), "部署未确认，正在核实节点配置")
	safe, cancelUndo := context.WithTimeout(a.ctx, 7*time.Second)
	defer cancelUndo()
	if e := a.undoGost(safe, d); e == nil {
		a.reasons.Delete(d.id())
		if d.PreviousStatus == 1 && d.Mode != "sync" && d.Mode != "repair" {
			return Fail("转发更新失败，已恢复原配置")
		}
		return Fail("转发部署失败，已停止候选服务，请检查端口和节点连接")
	}
	return Reply(-1, "转发未确认，面板将继续核实或清理。"+explain(err), Row{"id": d.id(), "pending": true})
}
func explain(err error) string {
	var f fault
	var r *wire.RemoteError
	if errors.As(err, &f) {
		return f.Error()
	}
	if errors.As(err, &r) {
		switch r.Code() {
		case 404:
			return "节点缺少服务配置"
		case 422:
			return "节点限速未就绪"
		case 429:
			return "节点繁忙"
		}
		return "节点未接受操作，请检查监听端口和配置"
	}
	if errors.Is(err, store.ErrConflict) {
		return "配置或授权已变化"
	}
	return "请检查节点连接"
}
func (a *App) undoGost(ctx context.Context, d deployment) error {
	current, e := store.One(ctx, a.DB, "SELECT f.status,o.operation_type FROM forward f JOIN forward_operation o ON o.forward_id=f.id WHERE f.id=? AND o.token=?", d.id(), d.Token)
	if e != nil || current.I("status") != -3 || current.S("operation_type") != "deploy" {
		return store.ErrConflict
	}
	if d.Mode != "create" && d.PreviousStatus == 1 && d.Mode != "repair" && d.Mode != "sync" && a.validChange(ctx, d, d.Old) {
		if d.Next.end() != d.Old.end() {
			if e = a.dropEnd(ctx, d.Next.end(), false); e != nil {
				// If a migration left an unverified candidate, close the reachable
				// old ingress as well. The intent keeps both ends reserved.
				_ = a.pauseAt(ctx, d.Old.end().Entry, d.Old.name()+"_tcp", d.Old.name()+"_udp")
				return e
			}
		}
		if e = a.writeGost(ctx, d.Old, false); e != nil {
			if e = a.dropEnd(ctx, d.Old.end(), false); e != nil {
				return e
			}
			if !a.validChange(ctx, d, d.Old) {
				return store.ErrConflict
			}
			if e = a.writeGost(ctx, d.Old, true); e != nil {
				return e
			}
		}
		return a.finishGost(ctx, d, d.Old, 1)
	}
	if d.Mode == "resume" {
		if e = a.stopGost(ctx, d.Old.end()); e != nil {
			return e
		}
		return a.finishGost(ctx, d, d.Old, 0)
	}
	if e = a.dropEnd(ctx, d.Next.end(), false); e != nil {
		return e
	}
	if d.Next.end() != d.Old.end() {
		if e = a.dropEnd(ctx, d.Old.end(), false); e != nil {
			return e
		}
	}
	return a.finishGost(ctx, d, d.Old, -1)
}
func (a *App) stopGost(ctx context.Context, d endpoint) error {
	entryErr := a.pauseAt(ctx, d.Entry, d.Name+"_tcp", d.Name+"_udp")
	var exitErr error
	if d.Exit != 0 {
		exitErr = a.pauseAt(ctx, d.Exit, d.Name+"_tls")
	}
	return errors.Join(entryErr, exitErr)
}
func (a *App) refreshForward(ctx context.Context, id int64, gen string) error {
	f, e := store.One(ctx, a.DB, "SELECT * FROM forward WHERE id=?", id)
	if e != nil {
		return e
	}
	if gen == "speed" {
		if f.S("effective_engine") != "gost" || f.I("status") != 1 {
			return store.ErrConflict
		}
		s, e := loadSpec(ctx, a.DB, f, nil, false)
		if e != nil {
			return e
		}
		if !allowed(s, millis()) {
			return store.ErrConflict
		}
		return a.bindSpeed(ctx, s)
	}
	c := &Call{App: a, Ctx: ctx, Body: Row{"id": id}}
	if res := c.changeForward("sync", gen); res.Code != 0 {
		return fmt.Errorf("同步未确认: %s", res.Msg)
	}
	return nil
}
