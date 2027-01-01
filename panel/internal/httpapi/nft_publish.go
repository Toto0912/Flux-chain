package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"slices"
	"strings"
	"time"
)

func (a *App) materialize(items []nft.PlanItem) []nft.PlanItem {
	out := slices.Clone(items)
	for i, it := range out {
		if it.TargetHealth != nil && (it.TargetHealth.UDPMode == "echo" || it.TargetHealth.UDPMode == "echo_fixed") {
			config := *it.TargetHealth
			config.UDPEchoKey = a.Auth.Keys.EchoKey()
			out[i].TargetHealth = &config
		}
	}
	return out
}

func (a *App) installEcho(ctx context.Context, l route.Layout, node int64, peer engine.Peer, listen string, rev, epoch int64) error {
	if !l.UDP() {
		return nil
	}
	for _, ep := range l.Endpoints {
		if ep.ID != node {
			continue
		}
		svc := l.Stun(ep, a.Auth.Keys.EchoKey(), listen, domainColumns(l, ep, rev, epoch))
		if e := peer.Call(ctx, "AddService", []gost.ServiceConfig{svc}, nil); e != nil {
			return e
		}
	}
	return nil
}

// checkJob runs before release of the ingress and again under
// the final transaction. No remote operation happens under a database lock.
func (a *App) publishJob(ctx context.Context, j *engine.Job, p *preflight, replay bool) (failure error) {
	defer func() {
		if failure != nil {
			mark, stop := context.WithTimeout(a.ctx, 3*time.Second)
			defer stop()
			_ = j.Pending(mark, a.DB, nft.ErrCatUnconfirmed, nftMessage(failure))
		}
	}()
	checked, deadline, e := a.checkJob(ctx, a.DB, j)
	if e != nil {
		return e
	}
	if p == nil {
		p = checked
	}
	if !p.current(a) {
		return engine.ErrIdentity
	}
	decided := false
	if a.managed && replay {
		decided, e = exists(ctx, a.DB, "SELECT 1 FROM resource_authority WHERE owner_kind=? AND owner_id=? AND purpose='candidate' AND generation=?", j.Owner.Kind, j.Owner.ID, j.Rev)
		if e != nil {
			return e
		}
	}
	if a.managed {
		owner := ownerOf(j).Key()
		ctx = session.WithScope(ctx, owner)
		for _, node := range j.Order {
			if err := a.readyKeys(ctx, node, p.live[node].SessionID, owner); err != nil {
				return err
			}
		}
	}
	var layout route.Layout
	if j.Chain() {
		layout, e = loadLayout(ctx, a.DB, j.Next)
		if e != nil {
			return e
		}
	}
	peers := map[int64]engine.Peer{}
	progress := map[int64]engine.ResumeStep{}
	for _, n := range j.Order {
		peer, e := a.peer(n)
		if e != nil || peer.InstanceID != j.Origins[n].InstanceID || peer.SID != p.live[n].SessionID {
			return engine.ErrIdentity
		}
		peers[n] = peer
		if replay && !decided {
			progress[n], e = j.InspectAction(ctx, peer)
			if e != nil {
				return e
			}
		}
	}
	var ticket *domainTicket
	if p.Requires && !j.Paused && !decided {
		// A committed activation or pending command owns its own DNS
		// evidence. Replaying it must not depend on today's resolver.
		var checks map[int64]int64
		if replay {
			checks = map[int64]int64{}
		}
		refresh := !replay
		for node, items := range j.Items {
			if len(items) == 0 || items[0].Role != "exit" && items[0].Role != "forward" {
				continue
			}
			state := progress[node]
			if replay && state.Action != "activate" && state.Command == "" {
				checks[node] = j.Recovery
				if state.Action == "restart" {
					checks[node] = j.Rev
				}
				refresh = true
			}
		}
		if refresh {
			ticket, e = a.ticketForJob(ctx, j, p, layout, checks)
			if e != nil {
				return e
			}
			if _, deadline, e = a.checkJob(ctx, a.DB, j); e != nil {
				return e
			}
		}
	}
	if j.Mode == engine.AutoRecover {
		if e = a.recoveryBarrier(ctx, j, peers); e != nil {
			return e
		}
		if _, deadline, e = a.checkJob(ctx, a.DB, j); e != nil {
			return e
		}
	}
	if j.FromGost {
		if e = a.stopPriorGost(ctx, j); e != nil {
			return e
		}
		if _, deadline, e = a.checkJob(ctx, a.DB, j); e != nil {
			return e
		}
	}
	actions := j.Actions()
	if a.managed {
		actions = []string{"prepare"}
	}
	if decided {
		actions = nil
	}
	for _, action := range actions {
		for _, n := range j.Order {
			if !p.current(a) {
				return engine.ErrIdentity
			}
			peer := peers[n]
			if action == "prepare" && progress[n].SkipPrepare() {
				continue
			}
			if n == j.Entry {
				if j.Chain() && action == "activate" {
					if e = j.Phase(ctx, a.DB, "DOWNSTREAM_READY"); e != nil {
						return e
					}
				}
				if _, deadline, e = a.checkJob(ctx, a.DB, j); e != nil {
					return e
				}
				if !p.current(a) {
					return engine.ErrIdentity
				}
			}
			items := a.materialize(j.Items[n])
			req, e := j.Request(peer, action, items)
			if e != nil {
				return e
			}
			if e = ticket.apply(&req); e != nil {
				return e
			}
			if e = progress[n].Apply(&req); e != nil {
				return e
			}
			if e = j.StartCommand(ctx, a.DB, peer, req); e != nil {
				return e
			}
			if !p.current(a) {
				return engine.ErrIdentity
			}
			var recheck func() (int64, error)
			if n == j.Entry {
				recheck = func() (int64, error) {
					if !p.current(a) {
						return 0, engine.ErrIdentity
					}
					_, end, err := a.checkJob(ctx, a.DB, j)
					return end, err
				}
			}
			r, until, sendErr := peer.Send(ctx, req, deadline, recheck)
			if e = j.FinishCommand(ctx, a.DB, req, r, until, sendErr); e != nil {
				return e
			}
			if sendErr != nil {
				if j.Mode == engine.AutoRecover {
					return sendErr
				}
				return a.rejectPlan(ctx, j, fmt.Errorf("node %d %s: %w", n, action, sendErr))
			}
			if action == "activate" && j.Chain() && n != j.Entry && layout.UDP() {
				if e = a.installEcho(ctx, layout, n, peer, p.bindings[n].Listen, j.Rev, j.Epoch); e != nil {
					return e
				}
			}
		}
		if j.Chain() {
			phase := "PREPARED"
			if action == "activate" {
				phase = "ENTRY_COMMITTED"
			}
			if e = j.Phase(ctx, a.DB, phase); e != nil {
				return e
			}
		}
	}
	if !p.current(a) {
		return engine.ErrIdentity
	}
	var trial *publication
	if a.managed {
		trial, e = a.nftTrial(ctx, j)
		if e != nil {
			return e
		}

	}
	if e = a.confirmJob(ctx, j, p, trial); e != nil {
		return e
	}
	if trial != nil && j.Paused {
		if e = a.permissions.Await(ctx, trial.targets(), true); e != nil {
			return e
		}
	} else if trial != nil {
		if e = a.awaitCommitted(ctx, trial); e != nil {
			return e
		}
	}
	if j.Chain() {
		a.routes.forget(j.Owner.ID)
		if !j.Paused {
			a.routes.submit(j.Owner.ID, false)
		}
	}
	if j.Mode != "create" {
		budget, stop := context.WithTimeout(ctx, 4*time.Second)
		defer stop()
		_ = a.cleanupOld(budget, j.Owner)
	}
	return nil
}

func (a *App) confirmJob(ctx context.Context, j *engine.Job, p *preflight, trial *publication) error {
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		id, at := j.Owner.ID, millis()
		data := chainData(j.Next)
		if j.Chain() {
			if _, e := store.One(ctx, tx, "SELECT id FROM user WHERE id=? AND role_id=0 AND status=1 LOCK IN SHARE MODE", j.Next.I("user_id")); e != nil {
				return e
			}
			if _, e := store.One(ctx, tx, "SELECT id FROM forward_chain WHERE id=? FOR UPDATE", id); e != nil {
				return e
			}
		} else {
			ledger, r, e := lockedForward(ctx, tx, id)
			if e != nil {
				return e
			}
			if r.I("status") != -3 {
				return store.ErrConflict
			}
			s, e := loadSpec(ctx, tx, j.Next, ledger.Owner, true)
			if e != nil {
				return e
			}
			if e = settleSpec(ledger, s); e != nil {
				return e
			}
			if !allowed(s, at) {
				return store.ErrConflict
			}
			if j.Mode == "create" || s.Rule.I("tunnel_id") != r.I("tunnel_id") {
				if e = s.capacity(ctx, tx, j.Mode == "create"); e != nil {
					return e
				}
			}
			data = forwardFields(j.Next)
			data["user_name"] = ledger.Owner.S("user")
		}
		if _, _, e := a.checkJob(ctx, tx, j); e != nil {
			return e
		}
		if !p.current(a) {
			return engine.ErrIdentity
		}
		if e := forbid(ctx, tx, "存在未确认的节点", "SELECT 1 FROM engine_operation_node WHERE op_id=? AND ack=0", j.Op); e != nil {
			return e
		}
		data["effective_engine"] = "nftables"
		data["status"] = j.Next.I("status")
		data["updated_time"] = max(at, j.Next.I("updated_time"))
		data["desired_rev"], data["confirmed_rev"], data["policy_epoch"] = j.Rev, j.Rev, j.Epoch
		if e := store.Update(ctx, tx, j.Table(), data, "id=? AND desired_rev=? AND policy_epoch=?", id, j.Rev, j.Epoch); e != nil {
			return e
		}
		if j.Chain() {
			step := "nft-deploy"
			if j.Mode == engine.AutoRecover {
				step = "lease_deploy"
			}
			if e := finishJournal(ctx, tx, id, step, false); e != nil {
				return e
			}
		} else {
			if e := store.RequireOne(ctx, tx, "DELETE FROM forward_operation WHERE forward_id=? AND engine_op_id=? AND operation_type='deploy'", id, j.Op); e != nil {
				return e
			}
			if j.Mode != "sync" {
				if _, e := tx.ExecContext(ctx, "DELETE FROM tunnel_sync WHERE forward_id=?", id); e != nil {
					return e
				}
			}
		}
		if trial != nil && j.Paused {
			if e := a.commitPausedKernel(ctx, tx, j, trial, at); e != nil {
				return e
			}
		} else if trial != nil {
			if e := trial.commit(ctx, tx, at, a.publicationMode()); e != nil {
				return fmt.Errorf("confirm authorization: %w", e)
			}
		}
		if e := j.Confirm(ctx, tx, at); e != nil {
			return e
		}
		// A reversible hold is enough to give the new engine exclusive
		// admission. Only the durable commit may make the old meters final.
		if trial != nil && j.FromGost && len(trial.Previous) > 0 {
			if e := store.RequireOne(ctx, tx, "UPDATE engine_operation SET retry_at=? WHERE op_id=? AND phase='CONFIRMED'", at, j.Op); e != nil {
				return e
			}
		}
		result := "SUCCEEDED"
		if j.Switch != "" && !j.FromGost {
			result = "RESTORED"
		}
		return engine.FinishSwitch(ctx, tx, j.Switch, result, j.Rev)
	})
}

func (a *App) resumePublish(ctx context.Context, r Row, kind string) error {
	op, e := store.One(ctx, a.DB, "SELECT * FROM engine_operation WHERE owner_kind=? AND owner_id=? AND rev=? AND policy_epoch=?", kind, r.I("id"), r.I("desired_rev"), r.I("policy_epoch"))
	if e != nil {
		return e
	}
	if op.I("retry_at") > millis() {
		return engine.ErrEvidence
	}
	j, e := engine.ReadJob(op)
	if e != nil {
		return e
	}
	if a.managed {
		if done, e := a.trialRecovery(ctx, j, op); done || e != nil {
			return e
		}
	}
	if op.S("phase") == "BLOCKED" {
		if op.S("failure_category") == "DEFINITE_NOT_APPLIED" {
			return a.abortJob(ctx, j)
		}
		return store.ErrConflict
	}
	return a.publishJob(ctx, j, nil, true)
}

func (a *App) pendingForwardEngine(ctx context.Context, f, op Row) error {
	if f != nil && f.I("status") == -3 && op.S("operation_type") == "deploy" {
		if strings.HasPrefix(op.S("engine_op_id"), "sw-") {
			return a.resumeToGost(ctx, nft.OwnerRef{Kind: "forward", ID: f.I("id")})
		}
		return a.resumePublish(ctx, f, "forward")
	}
	remove := f == nil || op.S("operation_type") == "remove"
	owner := nft.OwnerRef{Kind: "forward", ID: op.I("forward_id")}
	sw, err := engine.LoadSwitch(ctx, a.DB, owner)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var gostErr error
	if sw != nil && !a.managed {
		// The intent, not effective_engine, records both service names.
		// Delete the new listener even if the owner has already been detached.
		gostErr = a.cleanServices(ctx, op, true)
	}
	return errors.Join(gostErr, a.stopResources(ctx, owner, gostErr == nil && (remove || sw != nil)))
}
func (a *App) pendingChainEngine(ctx context.Context, r, j Row) error {
	switch j.S("kind") {
	case "switch-gost":
		return a.resumeToGost(ctx, nft.OwnerRef{Kind: "chain", ID: r.I("id")})
	case "nft-route":
		return a.resumeChoice(ctx, r, j)
	case "nft-deploy", "lease_fence", "lease_settle", "lease_retire", "lease_deploy":
		return a.resumePublish(ctx, r, "chain")
	case "nft-delete", "nft-pause":
		return a.completeChainStop(ctx, r.I("id"), j.S("kind"))
	}
	return store.ErrConflict
}
