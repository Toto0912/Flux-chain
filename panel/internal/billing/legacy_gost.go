//go:build dbtest

// Legacy input is executable only in the isolated compatibility suite.
package billing

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"time"
)

func Chain(ctx context.Context, tx *sql.Tx, r Row, d, u int64) error {
	delta, e := Add(r, d, u)
	if e != nil {
		return e
	}
	if d == 0 && u == 0 {
		return nil
	}
	return store.Update(ctx, tx, "forward_chain", delta, "id=?", r.I("id"))
}

// Debit assumes the owner, rule and grant are locked in that order. A final
// report from a stopped service still belongs to the recorded owner.
func (l *Ledger) Debit(f, g Row, d, u int64) error {
	if e := l.Settle(l.Owner, nil); e != nil {
		return e
	}
	if g != nil {
		if e := l.Settle(g, nil); e != nil {
			return e
		}
	}
	if d != 0 || u != 0 {
		if f != nil {
			delta, e := Add(f, d, u)
			if e != nil {
				return e
			}
			if e = store.Update(l.Ctx, l.Tx, "forward", delta, "id=?", f.I("id")); e != nil {
				return e
			}
		}
		for _, account := range []Row{l.Owner, g} {
			if account == nil {
				continue
			}
			delta, e := Add(account, d, u)
			if e != nil {
				return e
			}
			if e = l.Apply(account, delta, false); e != nil {
				return e
			}
		}
	}
	if l.Owner.I("role_id") != 0 {
		if !Valid(l.Owner, l.Now.UnixMilli()) {
			return l.Block(l.Owner)
		}
		if g != nil && !Valid(g, l.Now.UnixMilli()) {
			return l.Block(g)
		}
	}
	return nil
}

// A newly opened listener may upload while its publication is still
// pending. Only the recorded destination, in the correct switch phase,
// can generate GOST usage for an owner still published as nftables.
func openingGost(ctx context.Context, tx *sql.Tx, kind string, f Row) (*engine.Transition, error) {
	t, e := engine.LoadSwitch(ctx, tx, nft.OwnerRef{Kind: kind, ID: f.I("id")})
	if e != nil {
		return nil, e
	}
	goal := t.Details.Goal
	if t.Target != "gost" || t.Phase != "DEPLOYING_GOST" || t.Revision != f.I("desired_rev") || goal.I("id") != f.I("id") || goal.I("user_id") != f.I("user_id") || goal.S("effective_engine") != "gost" || goal.I("status") != 1 {
		return nil, ErrOwnership
	}
	return t, nil
}

func gostTunnel(ctx context.Context, tx *sql.Tx, f Row, node int64, name Service) (int64, error) {
	active := f.I("tunnel_id")
	switching := f.S("effective_engine") == "nftables"
	if f.I("status") == -3 {
		op, e := optional(ctx, tx, `SELECT target_tunnel,new_entry,new_exit,new_name,engine_op_id FROM forward_operation
			WHERE forward_id=? AND operation_type='deploy' AND switch_config IS NOT NULL AND token<>''`, name.ID)
		if e != nil {
			return 0, e
		}
		if op != nil && op.S("new_name") == fmt.Sprintf("%d_%d_%d", name.ID, name.UID, name.Grant) &&
			(node == op.I("new_entry") && name.Protocol != "tls" || node == op.I("new_exit") && (name.Protocol == "" || name.Protocol == "tls")) {
			if switching {
				t, err := openingGost(ctx, tx, "forward", f)
				if err != nil {
					return 0, err
				}
				if op.S("engine_op_id") != t.ID || op.I("target_tunnel") != t.Details.Goal.I("tunnel_id") {
					return 0, ErrOwnership
				}
			}
			return op.I("target_tunnel"), nil
		}
	}
	if switching {
		return 0, ErrOwnership
	}
	return active, nil
}

func Gost(ctx context.Context, tx *sql.Tx, node int64, name Service, r wire.TrafficReportItem) error {
	if r.D < 0 || r.U < 0 {
		return ErrInvalid
	}
	if name.Chain {
		f, e := store.One(ctx, tx, "SELECT id,in_node_id,in_flow,out_flow,user_id,effective_engine,desired_rev FROM forward_chain WHERE id=? FOR UPDATE", name.ID)
		if e != nil {
			return e
		}
		entry := f.I("in_node_id")
		if f.S("effective_engine") == "nftables" {
			t, err := openingGost(ctx, tx, "chain", f)
			if err != nil {
				return err
			}
			entry = t.Details.Goal.I("in_node_id")
		}
		if entry != node {
			return ErrOwnership
		}
		return Chain(ctx, tx, f, r.D, r.U)
	}
	l, e := Lock(ctx, tx, name.UID)
	if e != nil {
		return e
	}
	f, e := store.One(ctx, tx, "SELECT * FROM forward WHERE id=? FOR UPDATE", name.ID)
	if e != nil {
		return e
	}
	if f.I("user_id") != name.UID {
		return ErrOwnership
	}
	tid, e := gostTunnel(ctx, tx, f, node, name)
	if e != nil {
		return e
	}
	t, e := store.One(ctx, tx, "SELECT * FROM tunnel WHERE id=? LOCK IN SHARE MODE", tid)
	if e != nil {
		return e
	}
	entry := node == t.I("in_node_id") && name.Protocol != "tls"
	exit := t.I("type") == 2 && node == t.I("out_node_id") && (name.Protocol == "" || name.Protocol == "tls")
	if !entry && !exit {
		return ErrOwnership
	}
	grants, e := store.Rows(ctx, tx, "SELECT * FROM user_tunnel WHERE user_id=? AND tunnel_id=? FOR UPDATE", name.UID, t.I("id"))
	if e != nil {
		return e
	}
	var g Row
	if name.Grant == 0 {
		if len(grants) != 0 || l.Owner.I("role_id") != 0 {
			return ErrOwnership
		}
	} else {
		if len(grants) != 1 || grants[0].I("id") != name.Grant {
			return ErrOwnership
		}
		g = grants[0]
	}
	d, e := Charge(uint64(r.D), 0, t.S("traffic_ratio"), t.I("flow"))
	if e != nil {
		return e
	}
	u, e := Charge(uint64(r.U), 0, t.S("traffic_ratio"), t.I("flow"))
	if e != nil {
		return e
	}
	l.Now = time.Now()
	return l.Debit(f, g, d, u)
}
