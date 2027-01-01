package httpapi

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (a *App) authorityRunner() *permission.Runner {
	return &permission.Runner{DB: a.DB, Reclaim: a.reclaimAuthority, Normal: func() bool { return a.ready.Load() && a.managed && !a.maintenance() }, Replace: a.runReplacement, Opening: func(o wire.Owner) bool {
		return a.Control == nil || !a.Control.Held(groupKey(o.OwnerKind, o.OwnerID))
	}, Kernel: a.kernelReadback, SyncPrices: true, VerifyLimit: a.guardLimiter, Send: a.syncAuthority, Restrict: a.restrictAuthority, Enabled: func() bool { return a.ready.Load() && a.canReconcile() },
		Ready: func(ctx context.Context, id int64, sid string, keys ...string) error {
			return a.readyKeys(ctx, id, sid, keys...)
		},
		OnError: func(e error) { slog.Debug("authority attempt deferred", "class", fmt.Sprintf("%T", e)) },
		Connected: func(node int64) (wire.Site, string, bool) {
			i, ok := a.info(node)
			return wire.Site{NodeID: node, InstanceID: i.Instance, InstallationID: a.Control.Snapshot().Installation}, i.ID, ok && i.Active
		}}
}
func (a *App) startPermissions() {
	a.worker("authority-history", 3*time.Second, a.permissions.Collect)
	a.worker("authority-activity", 10*time.Minute, func(context.Context) error {
		a.leases.expireNotes(millis())
		a.permissions.LogActivity()
		return nil
	})
	for _, block := range []bool{true, false} {
		a.tasks.Add(1)
		go func(block bool) { defer a.tasks.Done(); a.permissions.Run(a.ctx, block) }(block)
	}
}
func recordStop(ctx context.Context, tx *sql.Tx, kind string, id int64, action string) error {
	state := permission.Paused
	if action == "delete" || action == "remove" || action == "detach" {
		state = permission.Deleted
	}
	_, e := permission.Intent(ctx, tx, wire.Owner{OwnerKind: kind, OwnerID: id}, state, "manual-"+action, millis())
	return e
}
func (c *Call) persistPause(kind string, seen Row) Result {
	return c.local(func(tx *sql.Tx) error {
		id := seen.I("id")
		current, e := store.One(c.Ctx, tx, "SELECT * FROM "+permission.Table(kind)+" WHERE id=? FOR UPDATE", id)
		if e != nil {
			return e
		}
		if current.I("user_id") != seen.I("user_id") || current.I("status") != seen.I("status") || current.I("policy_epoch") != seen.I("policy_epoch") {
			return store.ErrConflict
		}
		return recordStop(c.Ctx, tx, kind, id, "pause")
	})
}
func (c *Call) calendarEdit(kind string, edit accountEdit, apply func(*sql.Tx, billing.BoundaryPlan) error) Result {
	if !edit.changes.Has("flowResetTime") {
		return c.local(func(tx *sql.Tx) error { return apply(tx, billing.BoundaryPlan{}) })
	}
	p, e := billing.BeginBoundary(c.Ctx, c.DB, kind, edit.id, edit.changes.I("flowResetTime"), millis(), edit.check)
	if e != nil {
		if kind == billing.Grant {
			return Failure(grantLookupError(e))
		}
		return Failure(e)
	}
	if p.Next != 0 {
		defer func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(c.Ctx), 3*time.Second)
			defer cancel()
			if e := p.Cancel(ctx, c.DB, millis()); e != nil {
				slog.Warn("calendar reservation pending", "subject", p.ID)
			}
		}()
		until := time.Now().Add(6 * time.Second)
		for {
			nodes, e := p.Outstanding(c.Ctx, c.DB)
			if e != nil {
				return Failure(e)
			}
			if len(nodes) == 0 {
				break
			}
			for _, node := range nodes {
				if !c.online(node) {
					return c.boundaryPending(p, nodes)
				}
			}
			if time.Now().After(until) {
				return c.boundaryPending(p, nodes)
			}
			select {
			case <-c.Ctx.Done():
				return Failure(c.Ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return c.local(func(tx *sql.Tx) error { return apply(tx, p) })
}

func (c *Call) boundaryPending(p billing.BoundaryPlan, nodes []int64) Result {
	names, err := c.maintenanceNames()
	if err != nil {
		return Fail("节点尚未确认缩短许可或停流，原账期计划保持不变")
	}
	list := make([]string, 0, len(nodes))
	for _, id := range nodes {
		name := names[id]
		if name == "" {
			name = "原节点"
		}
		list = append(list, name)
	}
	return Fail(p.Message(list))
}
