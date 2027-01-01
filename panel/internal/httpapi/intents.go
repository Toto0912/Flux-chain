package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type endpoint struct {
	Entry, Exit int64
	Name        string
}

func end(id, uid, gid int64, tunnel Row) endpoint {
	dest := endpoint{Entry: tunnel.I("in_node_id"), Name: fmt.Sprintf("%d_%d_%d", id, uid, gid)}
	if tunnel.I("type") == 2 {
		dest.Exit = tunnel.I("out_node_id")
	}
	return dest
}
func currentEnd(ctx context.Context, q store.Queryer, f Row) (endpoint, error) {
	r, err := store.One(ctx, q, `SELECT t.in_node_id,t.out_node_id,t.type,g.id AS grant_id FROM tunnel t LEFT JOIN user_tunnel g ON g.tunnel_id=t.id AND g.user_id=? WHERE t.id=?`, f.I("user_id"), f.I("tunnel_id"))
	if err != nil {
		return endpoint{}, err
	}
	return end(f.I("id"), f.I("user_id"), r.I("grant_id"), r), nil
}
func nonzero(n int64) any {
	if n == 0 {
		return nil
	}
	return n
}
func intent(old, next endpoint, f Row, kind string) Row {
	return Row{"forward_id": f.I("id"), "target_tunnel": f.I("tunnel_id"), "token": wire.ID(), "operation_type": kind, "old_entry": old.Entry, "old_exit": nonzero(old.Exit), "old_name": old.Name, "new_entry": next.Entry, "new_exit": nonzero(next.Exit), "new_name": next.Name, "new_targets": f["remote_addr"], "new_health": f["target_health_config"], "remaining": -1, "rule_name": f.S("name")}
}

type resource struct {
	Bit, Node int64
	Name      string
	Chain     bool
}

func resources(op Row) []resource {
	var items []resource
	seen := make(map[string]bool)
	for i, p := range []string{"old_", "new_"} {
		entry, exit, base := op.I(p+"entry"), op.I(p+"exit"), op.S(p+"name")
		add := func(node, bit int64, suffix string) {
			k := fmt.Sprint(node, "/", base, suffix)
			if !seen[k] {
				seen[k] = true
				items = append(items, resource{bit << (i * 4), node, base + suffix, suffix == "_chains"})
			}
		}
		add(entry, 1, "_tcp")
		add(entry, 2, "_udp")
		if exit > 0 {
			add(entry, 4, "_chains")
			add(exit, 8, "_tls")
		}
	}
	return items
}
func (c *Call) detach(tx *sql.Tx, r Row, retired map[int64]bool) error {
	id := r.I("id")
	if e := recordStop(c.Ctx, tx, "forward", id, "detach"); e != nil {
		return e
	}
	op, e := store.One(c.Ctx, tx, "SELECT * FROM forward_operation WHERE forward_id=? FOR UPDATE", id)
	if errors.Is(e, sql.ErrNoRows) {
		prev, err := currentEnd(c.Ctx, tx, r)
		if err != nil {
			return err
		}
		op = intent(prev, prev, r, "remove")
		if _, e = store.Insert(c.Ctx, tx, "forward_operation", op); e != nil {
			return e
		}
	} else if e != nil {
		return e
	}
	if r.S("effective_engine") != "nftables" {
		if e = reserveGost(c.Ctx, tx, forwardSpec{Rule: r, Tunnel: Row{"in_node_id": op.I("old_entry"), "out_node_id": op.I("old_exit")}}, op.S("token"), "GOST_CLEANUP"); e != nil {
			return e
		}
	}
	// A pause acknowledgement does not mean its stored object was deleted.
	if op.S("operation_type") != "remove" {
		op["remaining"] = -1
	}
	var mask int64
	for _, item := range resources(op) {
		if !retired[item.Node] {
			mask |= item.Bit & op.I("remaining")
		}
	}
	if err := store.Update(c.Ctx, tx, "forward_operation", Row{"remaining": mask, "rule_name": r.S("name"), "operation_type": "remove"}, "forward_id=? AND token=?", id, op.S("token")); err != nil {
		return err
	}
	if _, err := tx.ExecContext(c.Ctx, "DELETE FROM tunnel_sync WHERE forward_id=?", id); err != nil {
		return err
	}
	// Engine resources remain linked by owner_id, including those of a
	// different candidate tunnel. The reconciler retires them before forgetting.
	return store.RequireOne(c.Ctx, tx, "DELETE FROM forward WHERE id=?", id)
}
