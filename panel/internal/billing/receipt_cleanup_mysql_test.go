//go:build dbtest

package billing

import (
	"database/sql"
	"errors"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (u *billTest) countReceipts(n int64) {
	u.Helper()
	u.eq(n, "SELECT COUNT(*) FROM meter_receipt WHERE stream_key=?", u.m.Stream.Key())
}

func TestReceiptBoundaries(t *testing.T) {
	for _, n := range []int64{0, 1, 2, 63, 64, 127, 128, 191, 192, 193} {
		if receiptLimit(n, false) != n-min(n, 64+n%64) || receiptLimit(n, true) != max(0, n-2) {
			t.Fatalf("boundary %d", n)
		}
	}
	for _, engine := range []string{"gost", "nftables"} {
		t.Run(engine, func(t *testing.T) {
			u := billSite(t, engine, "1", 1, 1, 15, date(5, 7))
			ps := u.series(1, 127, wire.Position{})
			u.countReceipts(127)
			pos := ps[126].RawEnd
			next := u.pack(ps[126].DueAt, pos, 128, 128, wire.Position{D: 1024, U: 512})
			// Roll back AFTER the SQL delete has succeeded.
			r, e := settle(u.ctx, u.db, u.m.Stream.Site, next, next.DueAt, func() error { return ErrRollback })
			if !errors.Is(e, ErrRollback) || r.ACK != nil {
				t.Fatal("rolled back ACK")
			}
			u.totals(127*1536, 127*1536, 127*1536)
			u.countReceipts(127)
			ack := u.send(next, next.DueAt)
			u.countReceipts(64)
			if u.send(next, next.DueAt+90*Day) != ack {
				t.Fatal("delayed retry changed")
			}
			u.eq(65, "SELECT MIN(seq) FROM meter_receipt WHERE stream_key=?", u.m.Stream.Key())
			u.eq(128*1536, "SELECT SUM(flow) FROM statistics_flow WHERE user_id=?", u.uid)
			u.totals(128*1536, 128*1536, 128*1536)
			tail := u.series(129, 191, next.RawEnd)
			u.countReceipts(127)
			final := u.terminal(192, 192, tail[62].DueAt, tail[62].RawEnd)
			ack = u.send(final, final.DueAt)
			u.countReceipts(2)
			if u.send(final, final.DueAt) != ack {
				t.Fatal("final replay")
			}
			u.send(tail[62], final.DueAt)
			u.confirmedEnd(true)
			u.totals(191*1536, 191*1536, 191*1536)
		})
	}
}

func TestReceiptReviewBoundary(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		t.Run(engine, func(t *testing.T) {
			u := billSite(t, engine, "1", 1, 1, 15, date(5, 4))
			old := u.series(1, 127, wire.Position{})[126]
			at := old.DueAt
			key := u.m.Stream.Key()
			p := u.pack(at+1000, old.RawEnd, 128, 128, wire.Position{D: 4 * mb}, wire.Position{D: 2 * mb}, wire.Position{D: 8 * mb})
			for _, when := range []int64{at + 1000, at + 8000} {
				u.ledger(when, func(l *Ledger, _ Row) error { return l.Clear(l.Owner, 1, nil) })
			}
			u.wait(p, at+20000)
			before := u.receipt(128)
			if before.Pending == nil || len(before.Allocated) == 0 {
				t.Fatal("missing pending evidence")
			}
			var v Review
			rr := u.one("SELECT evidence FROM billing_adjustment WHERE stream_key=? AND seq=128 AND state='review'", key)
			u.ok(wire.Strict([]byte(rr.S("evidence")), &v))
			for i := 0; i < 2; i++ {
				u.ok(Approve(u.ctx, u.db, 1, v, "核对原始采样点", at+25000))
			}
			if audit := u.sweep(new(ReceiptRotation), true, 2); audit.Blocked != 0 || audit.Pending != 1 || audit.Deleted != 0 {
				t.Fatal("pending not retained", audit)
			}
			incorrect := u.receipt(128)
			incorrect.Allocated[0].Amount.D += 100 * mb
			u.tx(func(tx *sql.Tx) error { return saveReceipt(u.ctx, tx, p, incorrect, true, at+25001) })
			u.reject(p, at+26000)
			u.tx(func(tx *sql.Tx) error { return saveReceipt(u.ctx, tx, p, before, true, at+27000) })
			u.eq(127, "SELECT last_seq FROM meter_stream WHERE stream_key=?", key)
			u.countReceipts(128)
			u.totals(0, 127*1536, 127*1536)
			ack := u.send(p, at+30000)
			u.countReceipts(64)
			u.totals(8*mb, 127*1536+14*mb, 127*1536+14*mb)
			pos := p.RawEnd
			for n := int64(129); n <= 192; n++ {
				q := u.pack(at+30000+(n-129)*5000, pos, n, n+2, wire.Position{D: 1024})
				u.send(q, q.DueAt)
				pos = q.RawEnd
			}
			u.countReceipts(65)
			after := u.receipt(128)
			if after.Pending != nil || len(after.Allocated) != 0 || after.ACK == nil || *after.ACK != ack || u.send(p, at+400000) != ack {
				t.Fatal("approval evidence changed")
			}
			u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND state='approved' AND actor_id=1 AND seq=128", key)
			u.eq(0, "SELECT COUNT(*) FROM billing_adjustment b JOIN meter_stream m ON b.stream_key=m.stream_key AND b.seq=m.last_seq+1 WHERE b.stream_key=? AND b.state IN ('review','approved')", key)
			u.totals(8*mb+65536, 127*1536+14*mb+65536, 127*1536+14*mb+65536)
		})
	}
}

func TestReceiptMixedEvidence(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 9))
	key := u.m.Stream.Key()
	ps := u.series(1, 127, wire.Position{})
	// An unsupported format, a noncanonical payload, an unreadable digest,
	// an adjustment, a full ACK and a conflicting final flag must all stay.
	u.exec("UPDATE meter_receipt SET result_json=? WHERE stream_key=? AND seq=1", `{"future":true}`, key)
	u.exec("UPDATE meter_receipt SET result_json=? WHERE stream_key=? AND seq=2", `{"charged":{"d":"1024"}}`, key)
	u.exec("UPDATE meter_receipt SET digest=? WHERE stream_key=? AND seq=3", "bad", key)
	u.exec("INSERT INTO billing_adjustment (stream_key,seq,segment,subject_kind,subject_id,period_id,reset_epoch,digest,evidence,state,created_at) VALUES (?,4,0,'user',?,1,0,?,'{}','resolved',?)", key, u.uid, ps[3].Digest, u.at)
	ack := ps[4].ACK(wire.Position{D: 1024, U: 512})
	u.tx(func(tx *sql.Tx) error { return saveReceipt(u.ctx, tx, ps[4], receipt{ACK: &ack}, true, u.at) })
	u.exec("UPDATE meter_receipt SET final_flag=1 WHERE stream_key=? AND seq=6", key)
	end := u.terminal(128, 128, ps[126].DueAt, ps[126].RawEnd)
	r := new(ReceiptRotation)
	result, e := r.Settle(u.ctx, u.db, u.m.Stream.Site, end, end.DueAt)
	u.ok(e)
	s := r.Status()
	if result.ACK == nil || s.Checked != 126 || s.Unknown != 4 || s.Linked != 1 || s.Evidence != 1 || s.Deleted != 120 || s.Batches != 1 {
		t.Fatalf("wrong retire page %+v", s)
	}
	u.countReceipts(8)
	u.send(ps[3], end.DueAt)
	if u.send(ps[4], end.DueAt) != ack {
		t.Fatal("protected ACK")
	}
	u.exec("DELETE FROM meter_receipt WHERE stream_key=? AND seq=4", key)
	u.reject(ps[3], end.DueAt)
	u.confirmedEnd(true)
}
