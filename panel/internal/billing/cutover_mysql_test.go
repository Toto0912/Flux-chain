//go:build dbtest && frozen199

package billing

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"os"
	"testing"
)

func TestMixedMeterHandoff(t *testing.T) {
	if os.Getenv("FC_DISPOSABLE_DB") != "1" {
		t.Fatal("disposable database required")
	}
	ctx := context.Background()
	db, e := store.Open(ctx, settings.Config{Host: "127.0.0.1:3306", User: "fixture", Password: os.Getenv("FC_PASS"), Name: "fresh126", Pool: 6, Zone: Zone})
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	u := billTest{T: t, db: db, ctx: ctx}
	origin := u.one("SELECT * FROM v2_origin WHERE id=1")
	at := origin.I("frozen_at") + 1000
	u.at = at
	row := u.one(`SELECT f.id,f.user_id,f.tunnel_id,t.in_node_id,t.flow,t.traffic_ratio,g.id AS grant_id FROM forward f JOIN tunnel t ON t.id=f.tunnel_id JOIN user_tunnel g ON f.user_id=g.user_id AND g.tunnel_id=f.tunnel_id WHERE f.in_port=15311`)
	u.uid, u.tid, u.gid, u.fid = row.I("user_id"), row.I("tunnel_id"), row.I("grant_id"), row.I("id")
	frozen := u.one("SELECT in_flow,out_flow FROM user WHERE id=?", u.uid)
	rule := u.one("SELECT in_flow,out_flow FROM forward WHERE id=?", u.fid)
	grant := u.one("SELECT in_flow,out_flow FROM user_tunnel WHERE id=?", u.gid)
	var delta uint64
	for i, eng := range []string{"gost", "nftables", "nftables", "gost"} {
		id := wire.ID()
		site := wire.Site{InstallationID: "migrated", NodeID: row.I("in_node_id"), InstanceID: "verified"}
		m := wire.Meter{Stream: wire.StreamKey{Site: site, StreamID: id, MeterEpoch: int64(i + 1)}, Owner: wire.Owner{OwnerKind: "forward", OwnerID: u.fid}, Generation: int64(i + 1), Engine: eng, BindingID: id, ResourceID: id, ServiceName: fmt.Sprintf("%d_%d_%d_tcp", u.fid, u.uid, u.gid), UserID: u.uid, GrantID: u.gid, TunnelID: u.tid, MeterBasis: "gost_payload", OriginRef: origin.S("batch")}
		if eng == "nftables" {
			m.MeterBasis = "nft_ip_bytes"
			m.Origin = wire.Position{D: 98765433, U: 12345679}
		}
		u.m = m
		u.p = wire.Price{PricingRev: 1, Ratio: row.S("traffic_ratio"), FlowMode: row.I("flow"), Base: m.Origin}
		u.register(m, u.p)
		u.register(m, u.p)
		p := u.pack(at, m.Origin, 1, 1, wire.Position{D: mb, U: mb})
		if i == 0 {
			u.tx(func(tx *sql.Tx) error {
				return Drain(ctx, tx, wire.DrainPoint{Stream: m.Stream, BindingID: id, StepID: "old", PricingRev: 1, At: at + 90, Raw: m.Origin})
			})
		}
		ack := u.send(p, at+5000)
		if again := u.send(p, at+7000); again != ack {
			t.Fatal("first ACK changed")
		}
		delta += ack.Charged.Total()
		if w := u.wallet(); len(w.Cursors) != i+1 || w.OfflineCapBytes != 128*mb {
			t.Fatal("duplicate wallet", len(w.Cursors))
		}
	}
	for _, v := range []struct {
		table  string
		before Row
		id     int64
	}{{"user", frozen, u.uid}, {"user_tunnel", grant, u.gid}, {"forward", rule, u.fid}} {
		u.eq(v.before.I("in_flow")+v.before.I("out_flow")+int64(delta), "SELECT in_flow+out_flow FROM "+v.table+" WHERE id=?", v.id)
	}
	u.eq(4, "SELECT COUNT(*) FROM meter_receipt")
	u.eq(1, "SELECT COUNT(*) FROM meter_stream WHERE state='draining' AND final_proof IS NULL")
	u.eq(0, "SELECT COUNT(*) FROM engine_usage_binding WHERE source_version='1.9.9' AND settlement_status NOT IN ('SETTLED','LEGACY_CLOSED')")
	t.Logf("B04 inherited=%d first four receipts delta=%d first active v2 origin independent", frozen.I("in_flow")+frozen.I("out_flow"), delta)
}
