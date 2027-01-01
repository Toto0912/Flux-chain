//go:build dbtest

package billing

import (
	"database/sql"
	"encoding/json"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (u *billTest) receipt(seq int64) receipt {
	u.Helper()
	r := u.one("SELECT * FROM meter_receipt WHERE stream_key=? AND seq=?", u.m.Stream.Key(), seq)
	stored, err := decodeReceipt(r, r.S("digest"))
	u.ok(err)
	return stored
}

func (u *billTest) terminal(seq, order, start int64, pos wire.Position) wire.Settlement {
	u.Helper()
	p := u.pack(start, pos, seq, order)
	p.StreamFinal = true
	p.Stop = &wire.StopEvidence{StoppedAt: start, Proof: "closed", StepID: "stop", Final: pos}
	p.Digest = p.Sum()
	return p
}

// One sample every five seconds. Keep the exact original packets for retries.
func (u *billTest) series(first, last int64, pos wire.Position) []wire.Settlement {
	u.Helper()
	var packets []wire.Settlement
	for i := first; i <= last; i++ {
		p := u.pack(u.at+5000*(i-1), pos, i, i, wire.Position{D: 1024, U: 512})
		u.send(p, p.DueAt)
		pos = p.RawEnd
		packets = append(packets, p)
	}
	return packets
}

func TestReceiptTariff(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		for _, state := range []string{"active", "draining"} {
			t.Run(engine+"/"+state, func(t *testing.T) {
				at := date(5, 6)
				u := billSite(t, engine, "1.0", 1, 1, 15, at)
				key := u.m.Stream.Key()
				old := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: 1024, U: 512})
				u.plan("edit", "1.0", "1.5")
				_, changes, e := Prices(u.ctx, u.db, u.m)
				u.ok(e)
				point := wire.PricePoint{Change: changes[0], At: at + 5000, Base: old.RawEnd}
				u.tx(func(tx *sql.Tx) error { return ApplyPrice(u.ctx, tx, point) })
				if state == "draining" {
					u.tx(func(tx *sql.Tx) error {
						return Drain(u.ctx, tx, wire.DrainPoint{Stream: u.m.Stream, BindingID: u.m.BindingID, StepID: "drain", PricingRev: 2, At: at + 6000, Raw: old.RawEnd})
					})
				}
				ack := u.send(old, at+15000)
				if ack.Charged.Total() != 1536 || u.receipt(1).ACK == nil || u.send(old, at+16000) != ack {
					t.Fatal("late tariff evidence lost")
				}
				u.p = point.Change.Price(point.Base)
				cur := u.pack(at+6000, old.RawEnd, 2, 2, wire.Position{D: 1024, U: 512})
				if u.send(cur, at+17000).Charged.Total() != 2304 || u.receipt(2).Charged == nil || u.send(old, at+18000) != ack {
					t.Fatal("current rate/replay")
				}
				u.totals(3840, 3840, 3840)
				u.at += 1000
				u.series(3, 128, cur.RawEnd)
				u.countReceipts(65)
				if u.send(old, at+700000) != ack {
					t.Fatal("old price not replayable after rotation")
				}
				u.eq(0, "SELECT COUNT(*) FROM meter_receipt WHERE stream_key=? AND seq=2", key)
				u.eq(1, "SELECT count(*) FROM meter_price WHERE stream_key=? AND pricing_rev=1 AND state='closed' AND end_d=1024 AND end_u=512", key)
			})
		}
	}
}

func TestReceiptCursor(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		t.Run(engine, func(t *testing.T) {
			u := billSite(t, engine, "1", 1, 1, 15, date(5, 6))
			key := u.m.Stream.Key()
			p := u.series(1, 1, wire.Position{})[0]
			q := u.terminal(2, 2, p.DueAt, p.RawEnd)
			now := q.DueAt
			u.exec("UPDATE meter_stream SET last_ack=NULL WHERE stream_key=?", key)
			u.reject(p, now)
			u.reject(q, now)
			orig := p.ACK(wire.Position{D: 1024, U: 512})
			// A full ACK does not require a second copy in last_ack.
			u.tx(func(tx *sql.Tx) error { return saveReceipt(u.ctx, tx, p, receipt{ACK: &orig}, true, now) })
			if u.send(p, now) != orig {
				t.Fatal("full replay failed")
			}
			for _, bad := range []string{"last_seq=0", "last_digest=REPEAT('0',64)", "raw_u=400", "charged_d=0", "state='ended'"} {
				u.exec("UPDATE meter_stream SET "+bad+" WHERE stream_key=?", key)
				u.reject(p, now)
				u.exec("UPDATE meter_stream SET last_seq=1,last_digest=?,raw_u=512,charged_d=1024,state='active' WHERE stream_key=?", p.Digest, key)
			}
			u.exec("UPDATE meter_receipt SET final_flag=1 WHERE stream_key=? AND seq=1", key)
			u.reject(p, now)
			u.exec("UPDATE meter_receipt SET final_flag=0 WHERE stream_key=? AND seq=1", key)
			u.send(q, now)
			if u.send(p, now) != orig {
				t.Fatal("early ACK after end")
			}
			conflict := p
			conflict.DueAt++
			u.reject(conflict, now)
			u.exec("UPDATE meter_stream SET final_proof=JSON_SET(final_proof,'$.proof','changed') WHERE stream_key=?", key)
			u.reject(q, now)
			u.totals(1536, 1536, 1536)
		})
	}
}

func TestReceiptGapReference(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		t.Run(engine, func(t *testing.T) {
			u := billSite(t, engine, "1", 1, 1, 15, date(5, 6))
			ps := u.series(1, 2, wire.Position{})
			a, b := ps[0], ps[1]
			key := u.m.Stream.Key()
			g := wire.MeterGap{Stream: u.m.Stream, BindingID: u.m.BindingID, LastTrusted: b.RawEnd, LastACK: 1, LastAt: b.DueAt, Missing: "verify", Available: "checkpoint"}
			for i := 0; i < 2; i++ {
				u.tx(func(tx *sql.Tx) error { return ReportGap(u.ctx, tx, u.m, g, b.DueAt+1000) })
			}
			if u.receipt(1).Charged == nil || u.receipt(2).ACK == nil {
				t.Fatal("missing gap anchor")
			}
			proof := wire.Continuity{Stream: g.Stream, BindingID: g.BindingID, ResourceID: u.m.ResourceID, Generation: u.m.Generation, OriginRef: u.m.OriginRef, Trusted: b.RawEnd, Reported: b.RawEnd, At: b.DueAt + 2000, Source: "original-checkpoint", Evidence: b.Digest}
			u.tx(func(tx *sql.Tx) error { return RestoreContinuity(u.ctx, tx, u.m, proof, proof.At) })
			u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND seq=1 AND subject_kind='receipt_pin' AND digest=? AND state='protected'", key, a.Digest)
			u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND seq=0 AND subject_kind='recovery' AND state='verified'", key)
			end := u.terminal(3, 3, proof.At+1000, b.RawEnd)
			u.send(end, end.DueAt)
			u.confirmedEnd(true)
			for _, p := range ps {
				u.send(p, end.DueAt)
			}
			// A pre-rotation database has the recovery proof but no direct pin.
			u.exec("DELETE FROM billing_adjustment WHERE stream_key=? AND subject_kind='receipt_pin'", key)
			r := OpenReceiptRotation(t.TempDir(), "lab", false)
			u.ok(r.PrepareLegacy(u.ctx, u.db))
			u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND subject_kind='receipt_pin' AND seq=1 AND digest=?", key, a.Digest)
			u.ok(r.SetPaused(false))
			if v := u.sweep(r, false, 3); v.Linked != 1 || v.Deleted != 0 || v.Blocked != 0 {
				t.Fatalf("legacy recovery reference: %+v", v)
			}
			u.send(a, end.DueAt)
			u.totals(3072, 3072, 3072)
		})
	}
}

func TestReceiptNoEvidence(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 6))
	key := u.m.Stream.Key()
	ps := u.series(1, 128, wire.Position{})
	at := ps[127].DueAt + 1000
	// A restore lacking an old row and an in-window row.
	u.exec("DELETE FROM meter_receipt WHERE stream_key=? AND seq IN (1,65)", key)
	r, e := Settle(u.ctx, u.db, u.m.Stream.Site, ps[0], at)
	u.ok(e)
	if r.ACK != nil || r.Reason != "历史回执不可用，请核对计量位置。" {
		t.Fatalf("old packet: %+v", r)
	}
	u.reject(ps[64], at)
	u.exec("INSERT INTO billing_adjustment(stream_key,seq,segment,subject_kind,subject_id,period_id,reset_epoch,digest,evidence,state,created_at) VALUES(?,1,0,'user',?,1,0,?,'{}','resolved',?)", key, u.uid, ps[0].Digest, at)
	u.reject(ps[0], at)
	conflict := ps[65]
	conflict.DueAt++
	u.reject(conflict, at)
	u.send(ps[65], at)
	u.exec("DELETE FROM meter_receipt WHERE stream_key=? AND seq=128", key)
	u.reject(ps[127], at)
	u.reject(ps[0], at)
	u.totals(128*1536, 128*1536, 128*1536)
}

func TestReceiptRetiredHost(t *testing.T) {
	for _, permanent := range []bool{false, true} {
		u := billSite(t, "gost", "1", 1, 1, 15, date(5, 9))
		key := u.m.Stream.Key()
		p := u.series(1, 48, wire.Position{})[47]
		q := u.pack(p.DueAt, p.RawEnd, 49, 49, wire.Position{D: 1024, U: 512})
		end := u.terminal(50, 50, q.DueAt, q.RawEnd)
		u.exec("DELETE FROM forward WHERE id=?", u.fid)
		at := end.DueAt + 10000
		for i := 0; i < 2; i++ {
			u.tx(func(tx *sql.Tx) error { _, e := MissingEnd(u.ctx, tx, u.m, at); return e })
		}
		u.countReceipts(48)
		if permanent {
			g, err := ReadGap(u.one("SELECT * FROM meter_stream WHERE stream_key=?", key))
			u.ok(err)
			g.Detail.Permanent, g.Detail.Reason = true, "原件核查后确认终点不可恢复"
			g.VerifiedAt, g.VerifiedBy = at+1, 1
			u.tx(func(tx *sql.Tx) error { return ReportGap(u.ctx, tx, u.m, g.Detail, g.VerifiedAt) })
			raw, err := json.Marshal(g)
			u.ok(err)
			u.exec("UPDATE meter_stream SET gap=? WHERE stream_key=?", string(raw), key)
			proof := RetiredHostProof{Source: "admin-retirement", ActorID: 1, RequestID: wire.ID(), Digest: wire.Fingerprint("test", g), StreamKey: key, BindingID: u.m.BindingID, ResourceID: u.m.ResourceID, Generation: u.m.Generation, GapAt: g.At, At: at + 2}
			u.tx(func(tx *sql.Tx) error { return ReleaseRetiredHost(u.ctx, tx, u.m, proof) })
			u.reject(q, at+3)
			u.reject(end, at+4)
			u.confirmedEnd(false)
			u.eq(1, "SELECT COUNT(*) FROM meter_stream WHERE stream_key=? AND state='gap' AND final_proof IS NULL AND cleanup_proof IS NOT NULL AND last_seq=48", key)
			if v := u.sweep(new(ReceiptRotation), false, 4); v.Deleted != 0 || v.Active != 1 {
				t.Fatal(v)
			}
			u.countReceipts(48)
			if blocked, e := Unverified(u.ctx, u.db, u.uid, u.m.Owner); e != nil || !blocked {
				t.Fatal("physical release cleared accounting guard", e)
			}
			u.eq(48*1536, "SELECT in_flow+out_flow FROM user WHERE id=?", u.uid)
			u.eq(48*1536, "SELECT SUM(flow) FROM statistics_flow WHERE user_id=?", u.uid)
		} else {
			for i := 0; i < 2; i++ {
				u.send(q, at+3)
				u.send(end, at+4)
			}
			u.confirmedEnd(true)
			u.countReceipts(3)
			u.eq(48, "SELECT MIN(seq) FROM meter_receipt WHERE stream_key=?", key)
			u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND subject_kind='recovery' AND state='verified'", key)
			u.eq(49*1536, "SELECT SUM(flow) FROM statistics_flow WHERE user_id=?", u.uid)
		}
		u.send(p, at+5)
	}
}

// A missing response leaves the node's last ACK behind the panel cursor.
// Neither a newer receipt nor physical release can replace that reference.
func TestReceiptRetiredGapReference(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		t.Run(engine, func(t *testing.T) {
			u := billSite(t, engine, "1", 1, 1, 15, date(5, 6))
			ps := u.series(1, 2, wire.Position{})
			key, head := u.m.Stream.Key(), ps[1]
			g := wire.MeterGap{Stream: u.m.Stream, BindingID: u.m.BindingID, LastTrusted: head.RawEnd,
				LastACK: 1, LastAt: head.DueAt, Missing: "counters", Permanent: true, Reason: "originals lost"}
			at := head.DueAt + 1000
			u.tx(func(tx *sql.Tx) error { return ReportGap(u.ctx, tx, u.m, g, at) })
			record, err := ReadGap(u.one("SELECT * FROM meter_stream WHERE stream_key=?", key))
			u.ok(err)
			record.VerifiedBy, record.VerifiedAt = 1, at
			data, err := json.Marshal(record)
			u.ok(err)
			u.exec("UPDATE meter_stream SET gap=? WHERE stream_key=?", string(data), key)
			release := wire.PhysicalRelease{Stream: g.Stream, BindingID: g.BindingID, ResourceID: u.m.ResourceID,
				Generation: u.m.Generation, StepID: "retire", At: at + 1, Preserved: true, Revoked: true,
				Stopped: true, Drained: true, KernelClear: true, Exclusive: true}
			u.tx(func(tx *sql.Tx) error { return ReleasePhysical(u.ctx, tx, u.m, release) })
			tx, err := u.db.BeginTx(u.ctx, nil)
			u.ok(err)
			defer tx.Rollback()
			exec := func(sql string, args ...any) { t.Helper(); _, err := tx.ExecContext(u.ctx, sql, args...); u.ok(err) }
			check := func(want bool) {
				t.Helper()
				r, err := store.One(u.ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=?", key)
				u.ok(err)
				m, c, _, err := AuditReceiptTail(u.ctx, tx, r)
				u.ok(err)
				if err = AuditRetiredGap(u.ctx, tx, r, m, c); (err == nil) != want {
					t.Fatalf("want valid=%t, got %v", want, err)
				}
			}
			check(true)
			exec("SAVEPOINT complete")
			exec("DELETE FROM meter_receipt WHERE stream_key=? AND seq=1", key)
			check(false)
			exec("ROLLBACK TO SAVEPOINT complete")
			check(true)
			exec("DELETE FROM billing_adjustment WHERE stream_key=? AND subject_kind='receipt_pin'", key)
			check(false)
			n, err := store.Scalar(u.ctx, tx, "SELECT count(*) FROM billing_adjustment WHERE stream_key=? AND subject_kind='receipt_pin'", key)
			u.ok(err)
			if n != 0 {
				t.Fatal("backup audit repaired a missing pin")
			}
			u.ok(tx.Rollback())
			u.confirmedEnd(false)
			u.totals(3072, 3072, 3072)
		})
	}
}
