//go:build dbtest

package billing

import (
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (u *billTest) sweep(r *ReceiptRotation, preview bool, maxPages int) SweepResult {
	u.Helper()
	key := u.m.Stream.Key()
	after := SweepCursor{Stream: u.one("SELECT COALESCE(MAX(stream_key),'') AS k FROM meter_stream WHERE stream_key<?", key).S("k")}
	var out SweepResult
	for i := 0; i < maxPages; i++ {
		v, e := r.Sweep(u.ctx, u.db, after, preview)
		u.ok(e)
		if v.Next.Stream != key || v.Next == after {
			u.Fatal("sweep did not advance", v)
		}
		out.Add(v)
		after = v.Next
		if after.Seq == 0 {
			return out
		}
	}
	return out
}

func (u *billTest) managedSeries(r *ReceiptRotation, first, last int64, pos wire.Position) wire.Settlement {
	u.Helper()
	var p wire.Settlement
	for n := first; n <= last; n++ {
		p = u.pack(u.at+5000*(n-1), pos, n, n, wire.Position{D: 1024, U: 512})
		result, e := r.Settle(u.ctx, u.db, u.m.Stream.Site, p, p.DueAt)
		u.ok(e)
		if result.ACK == nil || !result.ACK.Matches(p) {
			u.Fatal("no ACK", n)
		}
		pos = p.RawEnd
	}
	return p
}

func TestReceiptBackfill(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 8))
	dir := t.TempDir()
	key := u.m.Stream.Key()
	// The old writer never deleted an ordinary receipt.
	old := u.managedSeries(&ReceiptRotation{paused: true}, 1, 1000, wire.Position{})
	r := OpenReceiptRotation(dir, "lab", false)
	if r.SetPaused(false) == nil {
		t.Fatal("unverified database enabled")
	}
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	u.ok(r.SetPaused(false))
	latest := u.managedSeries(r, 1001, 1024, old.RawEnd)
	u.countReceipts(960)
	u.ok(r.SetPaused(true))
	if _, e := r.Sweep(u.ctx, u.db, SweepCursor{}, false); e == nil {
		t.Fatal("write during pause")
	}
	if v := u.sweep(r, true, 50); v.Eligible != 896 || v.Deleted != 0 {
		t.Fatalf("preview %+v", v)
	}
	u.countReceipts(960)
	u.ok(r.SetPaused(false))
	if v := u.sweep(r, false, 2); v.Deleted != 128 {
		t.Fatalf("two pages %+v", v)
	}
	r = OpenReceiptRotation(dir, "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	if v := u.sweep(r, false, 50); v.Deleted != 768 {
		t.Fatalf("restarted %+v", v)
	}
	u.countReceipts(64)
	if u.sweep(r, false, 50).Deleted != 0 {
		t.Fatal("sweep not idempotent")
	}
	u.eq(961, "SELECT MIN(seq) FROM meter_receipt WHERE stream_key=?", key)
	u.send(latest, latest.DueAt)
	u.totals(1024*1536, 1024*1536, 1024*1536)
	u.eq(1024*1536, "SELECT SUM(flow) FROM statistics_flow WHERE user_id=?", u.uid)
}

func TestReceiptSilentTerminal(t *testing.T) {
	u := billSite(t, "nftables", "1", 1, 1, 15, date(5, 10))
	key := u.m.Stream.Key()
	r := &ReceiptRotation{paused: true}
	last := u.managedSeries(r, 1, 144, wire.Position{})
	end := u.terminal(145, 145, last.DueAt, last.RawEnd)
	got, e := r.Settle(u.ctx, u.db, u.m.Stream.Site, end, end.DueAt)
	u.ok(e)
	u.countReceipts(145)
	// The first page has no eligible records. The scanner still reaches 65.
	u.exec(`INSERT INTO billing_adjustment(stream_key,seq,segment,subject_kind,subject_id,period_id,reset_epoch,digest,evidence,state,created_at)
SELECT stream_key,seq,0,'user',?,1,0,digest,'{}','resolved',created_at FROM meter_receipt WHERE stream_key=? AND seq<=64`, u.uid, key)
	r = new(ReceiptRotation)
	if v := u.sweep(r, false, 1); v.Next.Seq != 64 || v.Linked != 64 || v.Deleted != 0 {
		t.Fatalf("protected page %+v", v)
	}
	if v := u.sweep(r, false, 10); v.Ended != 1 || v.Checked != 143 || v.Linked != 64 || v.Deleted != 79 {
		t.Fatalf("silent end %+v", v)
	}
	u.countReceipts(66)
	if got.ACK == nil || u.send(end, end.DueAt) != *got.ACK {
		t.Fatal("terminal lost")
	}
	u.send(last, end.DueAt)
	u.confirmedEnd(true)
	u.totals(144*1536, 144*1536, 144*1536)
	u.exec("DELETE FROM meter_receipt WHERE stream_key=? AND seq=144", key)
	if v := u.sweep(r, false, 5); v.Blocked != 1 || v.Checked != 0 || v.Deleted != 0 {
		t.Fatalf("missing terminal predecessor not detected: %+v", v)
	}
}

func TestReceiptLegacyPrices(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 10))
	dir := t.TempDir()
	key := u.m.Stream.Key()
	p := u.series(1, 5, wire.Position{})[4]
	u.plan("change", "1", "1.5")
	// Pending alone does not change the confirmed version.
	u.tx(func(tx *sql.Tx) error {
		s, err := store.One(u.ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
		if err != nil {
			return err
		}
		return verifyLegacy(u.ctx, tx, s, 0)
	})
	u.eq(0, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND subject_kind='receipt_pin'", key)
	_, pending, e := Prices(u.ctx, u.db, u.m)
	u.ok(e)
	cut := wire.PricePoint{Change: pending[0], At: p.DueAt, Base: p.RawEnd}
	u.tx(func(tx *sql.Tx) error { return ApplyPrice(u.ctx, tx, cut) })
	u.p = cut.Change.Price(cut.Base)
	r := OpenReceiptRotation(dir, "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	u.ok(r.SetPaused(false))
	p = u.managedSeries(r, 6, 10, p.RawEnd)
	u.ok(r.SetPaused(true))
	r = OpenReceiptRotation(dir, "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	u.ok(r.BeforeRollback(u.ctx, u.db))
	p = u.managedSeries(r, 11, 13, p.RawEnd)
	r = OpenReceiptRotation(dir, "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	u.ok(r.SetPaused(false))
	u.managedSeries(r, 14, 128, p.RawEnd)
	u.eq(8, "SELECT COUNT(*) FROM meter_receipt WHERE stream_key=? AND seq<=64", key)
	u.eq(8, "SELECT COUNT(*) FROM meter_receipt WHERE stream_key=? AND (seq<=5 OR seq BETWEEN 11 AND 13)", key)
	u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND subject_kind='receipt_pin' AND seq=0", key)
	if v := u.sweep(r, true, 5); v.Legacy != 8 || v.Eligible != 0 {
		t.Fatalf("legacy snapshot widened %+v", v)
	}
	u.countReceipts(72)
}

func TestReceiptBlockedStream(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 12))
	u.managedSeries(&ReceiptRotation{paused: true}, 1, 128, wire.Position{})
	key := u.m.Stream.Key()
	u.exec(`INSERT INTO billing_adjustment(stream_key,seq,segment,subject_kind,subject_id,period_id,reset_epoch,digest,evidence,state,created_at)
        VALUES (?,0,-123,'recovery',?,1,0,?,'{}','verified',?)`, key, u.uid, wire.ID(), u.at)
	r := OpenReceiptRotation(t.TempDir(), "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	u.ok(r.SetPaused(false))
	if v := u.sweep(r, false, 2); v.Blocked != 1 || v.Deleted != 0 || len(v.Issues) != 1 || v.Issues[0].Stream != key || v.Issues[0].Reason == "" {
		t.Fatal("inconsistent stream cleaned", v)
	}
	u.countReceipts(128)
	other := billSite(t, "gost", "1", 1, 1, 15, date(5, 12))
	other.managedSeries(r, 1, 128, wire.Position{})
	other.countReceipts(64)
}

func TestReceiptSweepDiagnostics(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 8))
	key := u.m.Stream.Key()
	u.managedSeries(&ReceiptRotation{paused: true}, 1, 192, wire.Position{})
	r := new(ReceiptRotation)
	restore := u.withholdACK()
	for i := int64(1); i <= 2; i++ {
		scan := u.sweep(r, false, 4)
		if scan.Blocked != 1 || r.Status().Blocked != i || len(scan.Issues) != 1 {
			t.Fatal(scan, r.Status())
		}
	}
	if u.sweep(r, true, 4).Blocked != 1 || r.Status().Blocked != 2 {
		t.Fatal("preview counted as cleanup")
	}
	b, e := json.Marshal(r.Status())
	u.ok(e)
	if strings.Contains(string(b), "blockedStreams") || !strings.Contains(string(b), `"blockedEvents":2`) {
		t.Fatal(string(b))
	}
	restore()
	u.exec("UPDATE meter_receipt SET result_json=? WHERE stream_key=? AND (seq=1 OR seq BETWEEN 65 AND 68)", `{"unrecognized":"PRIVATE_RECEIPT"}`, key)
	u.exec("UPDATE meter_receipt SET digest='broken' WHERE stream_key=? AND seq=2", key)
	u.exec("UPDATE meter_receipt SET final_flag=1 WHERE stream_key=? AND seq=3", key)
	for _, preview := range []bool{true, false} {
		v := u.sweep(r, preview, 4)
		if v.Blocked != 0 || v.Unknown != 7 || v.Eligible != 121 || preview && v.Deleted != 0 || !preview && v.Deleted != 121 || len(v.UnknownSamples) != 5 {
			t.Fatal(v)
		}
		for i, n := range []int64{1, 2, 3, 65, 66} {
			row := v.UnknownSamples[i]
			if row.Seq != n || row.Stream != key || row.Reason == "" {
				t.Fatal(row)
			}
		}
		var aggregate SweepResult
		aggregate.Add(v)
		aggregate.Add(v)
		b, e = json.Marshal(aggregate)
		u.ok(e)
		if aggregate.Unknown != 14 || len(aggregate.UnknownSamples) != 5 || strings.Contains(string(b), "PRIVATE_RECEIPT") || !strings.Contains(string(b), `"blockedStreams":0`) {
			t.Fatal(string(b))
		}
	}
	u.countReceipts(71)
	u.totals(192*1536, 192*1536, 192*1536)
}
