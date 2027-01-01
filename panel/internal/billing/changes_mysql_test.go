//go:build dbtest

package billing

import (
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"testing"
)

func (u *billTest) plan(command, old, next string) {
	u.Helper()
	u.tx(func(tx *sql.Tx) error {
		a, b := Row{"traffic_ratio": old, "flow": 1}, Row{"traffic_ratio": next, "flow": 1}
		if e := PlanPrice(u.ctx, tx, u.tid, a, b, command, u.at+1); e != nil {
			return e
		}
		return store.Update(u.ctx, tx, "tunnel", b, "id=?", u.tid)
	})
}
func TestSettlementDBPriceDrain(t *testing.T) {
	for _, eng := range []string{"nftables", "gost"} {
		for _, first := range []string{"price", "drain"} {
			t.Run(eng+"-"+first, func(t *testing.T) {
				at := date(5, 6)
				u := billSite(t, eng, "0.5", 1, 1, 15, at)
				p := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: 2, U: 4})
				u.plan("edit", "0.5", "1.5")
				u.plan("edit", "0.5", "1.5")
				_, pending, e := Prices(u.ctx, u.db, u.m)
				u.ok(e)
				if len(pending) != 1 {
					t.Fatal("price duplicated")
				}
				cut := wire.PricePoint{Change: pending[0], At: at + 5000, Base: p.RawEnd}
				apply := func(tx *sql.Tx) error { return ApplyPrice(u.ctx, tx, cut) }
				rev := int64(1)
				d, v := int64(4), int64(6)
				if first == "price" {
					rev++
					u.tx(apply)
					d, v = 10, 14
				}
				drain := func(tx *sql.Tx) error {
					return Drain(u.ctx, tx, wire.DrainPoint{Stream: u.m.Stream, BindingID: u.m.BindingID, StepID: "stop", PricingRev: rev, At: at + 6000, Raw: p.RawEnd})
				}
				u.tx(drain)
				u.tx(drain)
				if first == "price" {
					u.tx(apply)
					u.p = cut.Change.Price(cut.Base)
				} else if u.db.Tx(u.ctx, apply) == nil {
					t.Fatal("late price")
				}
				// Receipt order does not choose the tariff.
				u.send(p, at+15000)
				u.send(p, at+16000)
				q := u.pack(at+5000, p.RawEnd, 2, 2, wire.Position{D: 6, U: 8})
				u.send(q, at+17000)
				u.eq(d, "SELECT in_flow FROM forward WHERE id=?", u.fid)
				u.eq(v, "SELECT out_flow FROM forward WHERE id=?", u.fid)
				u.totals(d+v, d+v, d+v)
				u.eq(rev, "SELECT pricing_rev FROM meter_stream WHERE stream_key=? AND state='draining'", u.m.Stream.Key())
				t.Logf("raw 8/12 charged %d/%d", d, v)
			})
		}
	}
	at := date(3, 16)
	u := billSite(t, "nftables", "0.5", 1, 1, 15, at)
	first := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: 3, U: 3})
	u.plan("p2", "0.5", "1.5")
	u.plan("p3", "1.5", "1")
	_, pending, e := Prices(u.ctx, u.db, u.m)
	u.ok(e)
	if len(pending) != 2 {
		t.Fatal("missing intermediate price")
	}
	second := wire.PricePoint{Change: pending[1], At: at + 16000, Base: wire.Position{D: 6, U: 6}}
	late := func(tx *sql.Tx) error { return ApplyPrice(u.ctx, tx, second) }
	if u.db.Tx(u.ctx, late) == nil {
		t.Fatal("applied price out of order")
	}
	u.tx(func(tx *sql.Tx) error {
		return ApplyPrice(u.ctx, tx, wire.PricePoint{Change: pending[0], At: at + 5000, Base: first.RawEnd})
	})
	u.tx(late)
	u.p = pending[0].Price(first.RawEnd)
	u.send(first, at+18000)
	a := u.pack(at+5000, first.RawEnd, 2, 2, wire.Position{D: 1, U: 2})
	b := u.pack(at+10000, a.RawEnd, 3, 3, wire.Position{D: 2, U: 1})
	u.send(a, at+19000)
	u.send(b, at+20000)
	u.send(b, at+21000)
	u.totals(10, 10, 10)
	u.eq(5, "SELECT in_flow FROM forward WHERE id=?", u.fid)
	u.eq(5, "SELECT out_flow FROM forward WHERE id=?", u.fid)
}
func TestSettlementDBDetached(t *testing.T) {
	at := date(3, 17)
	for _, eng := range []string{"gost", "nftables"} {
		u := billSite(t, eng, "1.5", 2, 1, 15, at)
		p := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: 128, U: 128})
		u.exec("DELETE FROM user_tunnel WHERE id=?", u.gid)
		var replacement int64
		u.tx(func(tx *sql.Tx) error {
			var e error
			replacement, e = CreateSubject(u.ctx, tx, Row{"user_id": u.uid, "tunnel_id": u.tid, "exp_time": at + 30*Day, "flow": 20, "flow_reset_time": 1, "num": 20, "status": 1}, at+4000)
			return e
		})
		u.send(p, at+7000)
		u.send(p, at+8000)
		u.eq(768, "SELECT in_flow+out_flow FROM user WHERE id=?", u.uid)
		u.eq(768, "SELECT in_flow+out_flow FROM billing_period WHERE subject_kind='grant' AND subject_id=?", u.gid)
		u.eq(0, "SELECT in_flow+out_flow FROM user_tunnel WHERE id=?", replacement)
		u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND state='archived'", u.m.Stream.Key())
		q := p
		q.Seq++
		q.RawStart = p.RawEnd
		q.RawEnd = wire.Position{D: 256, U: 256}
		q.Samples = []wire.MeterSample{{StartAt: at + 5000, EndAt: at + 9000, Order: 2, Raw: p.RawEnd}}
		if eng == "nftables" {
			q.Samples[0].Raw = q.RawEnd
		}
		q.Digest = q.Sum()
		u.exec("DELETE FROM user WHERE id=?", u.uid)
		u.exec("DELETE FROM forward WHERE id=?", u.fid)
		u.send(q, at+12000)
		u.send(q, at+14000)
		u.eq(3, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND seq=2 AND state='archived'", u.m.Stream.Key())
		u.eq(1536, "SELECT in_flow+out_flow FROM billing_period WHERE subject_kind='user' AND subject_id=?", u.uid)
	}
}
func TestSettlementDBGap(t *testing.T) {
	at := date(4, 4)
	for _, engine := range []string{"gost", "nftables"} {
		u := billSite(t, engine, "1", 1, 1, 15, at)
		p := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: mb})
		gap := wire.MeterGap{Stream: u.m.Stream, BindingID: u.m.BindingID, LastTrusted: p.RawEnd, LastAt: at + 5000, Missing: "last interval", Available: "checkpoint"}
		save := func(tx *sql.Tx) error { return ReportGap(u.ctx, tx, u.m, gap, at+10000) }
		u.tx(save)
		prior := u.send(p, at+12000)
		gap.Permanent = true
		gap.Reason = "original counter gone"
		u.tx(save)
		u.tx(save)
		q := u.pack(at+5000, p.RawEnd, 2, 2)
		q.StreamFinal = true
		q.Stop = &wire.StopEvidence{StoppedAt: at + 9999, Proof: "invalid", StepID: "stop", Final: p.RawEnd}
		u.reject(q, at+15000)
		release := wire.PhysicalRelease{Stream: u.m.Stream, BindingID: u.m.BindingID, ResourceID: u.m.ResourceID, Generation: u.m.Generation, StepID: "physical", At: at + 15001, Preserved: true, Revoked: true, Stopped: true, Drained: true, Exclusive: true}
		clean := func(tx *sql.Tx) error { return ReleasePhysical(u.ctx, tx, u.m, release) }
		if u.db.Tx(u.ctx, clean) == nil {
			t.Fatal("released without kernel cleanup")
		}
		release.KernelClear = true
		u.tx(clean)
		u.tx(clean)
		// Physical release does not consume the original billing receipt.
		if got := u.send(p, at+25000); got != prior {
			t.Fatal("old charge changed after release")
		}
		conflict := p
		conflict.DueAt++
		u.reject(conflict, at+26000)
		u.totals(mb, mb, mb)
		u.ledger(at+30000, func(l *Ledger, g Row) error { return l.Clear(l.Owner, 1, nil) })
		u.eq(1, "SELECT last_seq FROM meter_stream WHERE stream_key=? AND state='gap' AND final_proof IS NULL AND cleanup_proof IS NOT NULL", u.m.Stream.Key())
		m := u.m
		m.Stream.StreamID = wire.ID()
		m.BindingID = wire.ID()
		if e := u.db.Tx(u.ctx, func(tx *sql.Tx) error { return Register(u.ctx, tx, m, u.p, at+40000) }); !errors.Is(e, ErrGap) {
			t.Fatal("new generation released missing usage", e)
		}
		other := billSite(t, engine, "1", 1, 1, 15, at)
		other.send(other.pack(at, wire.Position{}, 1, 1, wire.Position{U: 256}), at+5000)
		other.totals(256, 256, 256)
	}
}
