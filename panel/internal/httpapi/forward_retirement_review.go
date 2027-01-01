package httpapi

import (
	"context"
	"database/sql"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

const awaitingHost = " FROM operation_request WHERE kind='retire-gost' AND stage='awaiting-gap'"

// A host may have disappeared permanently. Keep its original operation and
// reservations until every missing stream has a separate, attributable review.
// If it returns, only its normal online cleanup can establish what survived.
func (a *App) finishRetirements(ctx context.Context, op Row) error {
	id := op.I("forward_id")
	rows, err := store.Rows(ctx, a.DB, "SELECT *"+awaitingHost+" AND result_id=?", id)
	if err != nil {
		return err
	}
	for _, r := range rows {
		h, err := billing.ReadHostRetirement(r)
		if err != nil || h.Operation != op.S("token") {
			return store.ErrConflict
		}
		err = a.DB.Tx(ctx, func(tx *sql.Tx) error {
			active, err := store.One(ctx, tx, "SELECT o.*"+detached+" AND o.forward_id=? AND o.operation_type='remove' AND o.token=? FOR UPDATE", id, h.Operation)
			if err != nil {
				return err
			}
			last, err := lastConnection(ctx, tx, h.NodeID)
			if err != nil {
				return err
			}
			stage := "invalidated"
			if _, live := a.info(h.NodeID); !live && last == h.LastOnline {
				if err = finishRetirement(ctx, tx, active, h, r.S("digest")); err != nil {
					return err
				}
				if _, live := a.info(h.NodeID); live {
					return store.ErrConflict
				}
				stage = "completed"
			}
			return store.RequireOne(ctx, tx, "UPDATE operation_request SET stage=?,updated_at=? WHERE actor_id=? AND kind='retire-gost' AND request_id=? AND digest=? AND stage='awaiting-gap'", stage, millis(), h.Actor, h.RequestID(), r.S("digest"))
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func finishRetirement(ctx context.Context, tx *sql.Tx, op Row, h billing.HostRetirement, digest string) error {
	var bits int64
	for _, it := range resources(op) {
		if it.Node == h.NodeID {
			bits |= it.Bit
		}
	}
	mask := affected(op)
	if mask&bits == 0 {
		return store.ErrConflict
	}
	ts, err := hostTargets(ctx, tx, h.OwnerID, h.NodeID)
	if err != nil {
		return err
	}
	if len(ts) != len(h.Scopes) {
		return store.ErrConflict
	}
	if err = forbid(ctx, tx, "仍有内核资源或尾账待核实", "SELECT 1 FROM engine_resource WHERE owner_kind='forward' AND owner_id=? AND node_id=? AND state NOT IN ('RETIRED','REMOVED')", h.OwnerID, h.NodeID); err != nil {
		return err
	}
	at, count := millis(), 0
	for i, t := range ts {
		if t.Scope != h.Scopes[i] {
			return store.ErrConflict
		}
		obj := t.Scope.Object
		if obj.Port > 0 {
			p, e := store.One(ctx, tx, "SELECT owner_kind,owner_id,phase FROM node_port_reservation WHERE node_id=? AND port=? FOR UPDATE", h.NodeID, obj.Port)
			if e != nil {
				return e
			}
			if p.S("owner_kind") != "forward" || p.I("owner_id") != h.OwnerID || p.S("phase") != "GOST_CLEANUP" && p.S("phase") != "GOST_PENDING" {
				return reject("端口 %d 的归属待核实，已保留清理记录", obj.Port)
			}
		}
		for _, m := range t.Meters {
			key := m.Stream.Key()
			gapAt, unresolved := h.Gaps[key]
			if !unresolved {
				ok, e := billing.ConfirmedEnd(ctx, tx, m)
				if e != nil {
					return e
				}
				if !ok {
					return store.ErrConflict
				}
				continue
			}
			proof := billing.RetiredHostProof{Source: "admin-retirement", ActorID: h.Actor, RequestID: h.RequestID(), Digest: digest, StreamKey: key,
				BindingID: m.BindingID, ResourceID: m.ResourceID, Generation: m.Generation, GapAt: gapAt, At: at}
			if e := billing.ReleaseRetiredHost(ctx, tx, m, proof); e != nil {
				if e == billing.ErrGap {
					return reject("物理退役已登记，等待逐项核实计量缺口")
				}
				return e
			}
			count++
		}
		if err = permission.Retire(ctx, tx, t.Scope, at); err != nil {
			return err
		}
	}
	if count != len(h.Gaps) {
		return store.ErrConflict
	}
	return store.RequireOne(ctx, tx, "UPDATE forward_operation SET remaining=? WHERE forward_id=? AND token=? AND operation_type='remove'", mask&^bits, h.OwnerID, h.Operation)
}
