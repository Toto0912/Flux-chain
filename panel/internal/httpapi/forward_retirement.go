package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func hostTargets(ctx context.Context, tx *sql.Tx, id, node int64) ([]permission.Target, error) {
	rows, err := store.Rows(ctx, tx, "SELECT * FROM resource_authority WHERE owner_kind='forward' AND owner_id=? AND node_id=? AND purpose<>'retired' ORDER BY scope_key FOR UPDATE", id, node)
	if err != nil {
		return nil, err
	}
	targets := make([]permission.Target, 0, len(rows))
	for _, r := range rows {
		t, e := permission.Decode(r)
		if e != nil {
			return nil, e
		}
		s := t.Scope
		if s.Owner != (wire.Owner{OwnerKind: "forward", OwnerID: id}) || s.Object.Site.NodeID != node || s.Object.Engine != "gost" {
			return nil, store.ErrConflict
		}
		for _, m := range t.Meters {
			if m.Owner != s.Owner || m.Stream.Site != s.Object.Site || m.Generation != s.Object.Generation || m.ResourceID != s.Object.ResourceID {
				return nil, store.ErrConflict
			}
		}
		targets = append(targets, t)
	}
	return targets, nil
}

// Only the administrator of a detached rule may attest permanent removal.
// A lost connection, expired lease or force-delete is never such a record.
func (c *Call) recordRetirement(tx *sql.Tx, op Row, node int64) (bool, error) {
	ctx, id := c.Ctx, op.I("forward_id")
	reason := strings.TrimSpace(c.Body.S("reason"))
	if len([]rune(reason)) > 500 {
		return false, reject("退役依据最多 500 字")
	}
	last, err := lastConnection(ctx, tx, node)
	if err != nil {
		return false, err
	}
	h := billing.HostRetirement{OwnerID: id, NodeID: node, Operation: op.S("token"), Actor: c.Actor.ID, At: millis(), LastOnline: last, Reason: reason, Gaps: map[string]int64{}}
	if err = forbid(ctx, tx, "已记录物理退役，请先核实未结计量", "SELECT 1 FROM operation_request WHERE kind='retire-gost' AND stage='awaiting-gap' AND request_id=?", h.RequestID()); err != nil {
		return false, err
	}
	ts, err := hostTargets(ctx, tx, id, node)
	if err != nil {
		return false, err
	}
	for _, t := range ts {
		h.Scopes = append(h.Scopes, t.Scope)
		for _, m := range t.Meters {
			gapAt, e := billing.MissingEnd(ctx, tx, m, h.At)
			if e != nil {
				return false, e
			}
			if gapAt > 0 {
				h.Gaps[m.Stream.Key()] = gapAt
			}
		}
	}
	stage := "completed"
	if len(h.Gaps) > 0 {
		if h.Reason == "" {
			return false, reject("请填写旧主机已销毁、旧配置已清除的核实依据")
		}
		stage = "awaiting-gap"
	} else {
		for _, s := range h.Scopes {
			if err = permission.Retire(ctx, tx, s, h.At); err != nil {
				return false, err
			}
		}
	}
	raw, err := json.Marshal(h)
	if err != nil {
		return false, err
	}
	_, err = store.Insert(ctx, tx, "operation_request", Row{"actor_id": h.Actor, "kind": "retire-gost", "request_id": h.RequestID(), "digest": h.Digest(), "result_id": id, "stage": stage, "detail": string(raw), "created_at": h.At, "updated_at": h.At})
	return len(h.Gaps) > 0, err
}

func lastConnection(ctx context.Context, tx *sql.Tx, node int64) (int64, error) {
	r, err := store.One(ctx, tx, "SELECT last_online_time FROM node WHERE id=? FOR UPDATE", node)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return r.I("last_online_time"), err
}

func retiredForward(ctx context.Context, q store.Queryer, id int64) error {
	return forbid(ctx, q, "仍需核实旧节点的转发资源", "SELECT 1 FROM resource_authority WHERE owner_kind='forward' AND owner_id=? AND purpose<>'retired'", id)
}
