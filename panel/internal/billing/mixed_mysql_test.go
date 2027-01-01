//go:build dbtest

package billing

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"testing"
)

func TestSettlementDBTwoEnginesStop(t *testing.T) {
	for _, first := range []string{"gost", "nftables"} {
		at := date(6, 2)
		u := billSite(t, first, "1", 1, 1, 15, at)
		x := *u
		x.m.Stream.StreamID = wire.ID()
		x.m.BindingID = wire.ID()
		x.m.ResourceID = "second"
		if first == "gost" {
			x.m.Engine = "nftables"
			x.m.MeterBasis = "nft_ip_bytes"
		} else {
			x.m.Engine = "gost"
			x.m.MeterBasis = "gost_payload"
		}
		x.fid, _ = store.Insert(u.ctx, u.db, "forward", Row{"user_id": u.uid, "user_name": "other", "name": "other", "tunnel_id": u.tid, "in_port": 1235, "remote_addr": "127.0.0.1:1236", "created_time": at, "updated_time": at, "status": 1})
		x.m.Owner.OwnerID = x.fid
		x.m.ServiceName = fmt.Sprintf("%d_%d_%d_tcp", x.fid, u.uid, u.gid)
		x.register(x.m, x.p)
		if n, e := store.Scalar(u.ctx, u.db, "SELECT COUNT(*) FROM authority_counter"); e != nil {
			t.Fatal(e)
		} else if n == 0 {
			u.tx(func(tx *sql.Tx) error { return store.InitializeAllocator(u.ctx, tx, "lab") })
		}
		for _, v := range []*billTest{u, &x} {
			s := wire.Scope{Object: wire.Object{Site: v.m.Stream.Site, Engine: v.m.Engine, Address: "::", Role: "entry", Protocol: "tcp", Generation: 1, ResourceID: v.m.ResourceID, Token: "configured", Port: 1235}, Owner: v.m.Owner, ConfigDigest: "initial", PolicyEpoch: 1, PathRev: 1, MemberDigest: "initial"}
			goal, _ := json.Marshal(Row{"scope": s, "meters": []wire.Meter{v.m}})
			_, e := store.Insert(v.ctx, v.db, "resource_authority", Row{"scope_key": wire.Fingerprint("authority-key", s.Key()), "node_id": 1, "instance_id": "n1", "owner_kind": "forward", "owner_id": v.fid, "user_id": u.uid, "grant_id": u.gid, "resource_id": v.m.ResourceID, "generation": 1, "policy_epoch": 1, "path_rev": 1, "member_digest": "initial", "purpose": "entry", "mode_epoch": 1, "authority_rev": 1, "goal": string(goal), "planned_until": at + 30000})
			v.ok(e)
		}
		u.ledger(at, func(l *Ledger, g Row) error { return l.Apply(l.Owner, Row{"flow": 1, "in_flow": GiB - 90*mb}, false) })
		u.exec("DELETE FROM node_authority_sync WHERE scope_kind='forward' AND scope_id IN (?,?)", u.fid, x.fid)
		p := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: 20 * mb})
		q := x.pack(at, wire.Position{}, 1, 1, wire.Position{U: 70 * mb})
		u.send(p, at+5010)
		u.eq(0, "SELECT count(*) FROM node_authority_sync WHERE scope_kind='forward' AND scope_id IN (?,?)", u.fid, x.fid)
		x.send(q, at+5020)
		u.send(p, at+6000)
		x.send(q, at+6010)
		w := u.wallet()
		if w.UserBalance.RemainingBytes != 0 || len(w.Cursors) != 2 {
			t.Fatal("billing not shared")
		}
		u.eq(2, "SELECT COUNT(*) FROM rule_intent WHERE owner_kind='forward' AND owner_id IN (?,?) AND intent='disabled' AND reason='quota'", u.fid, x.fid)
		u.eq(2, "SELECT COUNT(*) FROM node_authority_sync WHERE scope_kind='forward' AND scope_id IN (?,?) AND deny_rev>0", u.fid, x.fid)
		u.ledger(at+11000, func(l *Ledger, g Row) error { return l.Apply(l.Owner, Row{"flow": 2}, false) })
		u.ledger(date(7, 1), func(l *Ledger, g Row) error { return l.Settle(l.Owner, nil) })
		u.eq(2, "SELECT count(*) FROM forward WHERE id IN (?,?) AND status=-2", u.fid, x.fid)
		u.eq(2, "SELECT COUNT(*) FROM node_authority_sync WHERE scope_kind='forward' AND scope_id IN (?,?) AND deny_rev>0 AND sync_rev>deny_rev", u.fid, x.fid)
		u.eq(90*mb, "SELECT in_flow+out_flow FROM user_tunnel WHERE id=?", u.gid)
		u.eq(0, "SELECT in_flow+out_flow FROM user WHERE id=?", u.uid)
		t.Log("I01 first engine", first, "shared 90 MiB charged once; 2 disabled, intent retained")
	}
}
func TestSettlementDBChain(t *testing.T) {
	for i, engine := range []string{"gost", "nftables"} {
		at := date(5, 12)
		u := billSite(t, engine, "1", 1, 1, 15, at)
		id, e := store.Insert(u.ctx, u.db, "forward_chain", Row{"name": "test-chain", "in_node_id": 1, "user_id": u.uid, "in_port": 20001 + i, "target_host": "127.0.0.1", "target_port": 443, "hops_json": "[]", "paths_json": "[]", "endpoint_ports_json": "{}", "created_time": at, "updated_time": at})
		u.ok(e)
		m := u.m
		m.Stream.StreamID = wire.ID()
		m.BindingID = wire.ID()
		m.ResourceID = "chain"
		m.Owner = wire.Owner{OwnerKind: "chain", OwnerID: id}
		m.ServiceName = fmt.Sprintf("fc_%d_tcp", id)
		m.StatsOnly = true
		m.GrantID = 0
		m.TunnelID = 0
		u.register(m, u.p)
		p := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: 128, U: 127})
		p.Meter = m
		p.GrantPeriod = nil
		p.Digest = p.Sum()
		u.send(p, at+6000)
		u.send(p, at+6500)
		u.eq(255, "SELECT in_flow+out_flow FROM forward_chain WHERE id=?", id)
		u.totals(0, 0, 0)
		m.Stream.Site.NodeID = 2
		if u.db.Tx(u.ctx, func(tx *sql.Tx) error { return Register(u.ctx, tx, m, u.p, at) }) == nil {
			t.Fatal("accepted relay as entry")
		}
	}
}
