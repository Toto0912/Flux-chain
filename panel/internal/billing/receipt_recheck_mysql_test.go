//go:build dbtest

package billing

import (
	"database/sql"
	"encoding/json"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (u *billTest) review(r *ReceiptRotation, confirm string) ReceiptReview {
	u.Helper()
	v, err := r.Recheck(u.ctx, u.db, u.m.Stream.Key(), confirm)
	u.ok(err)
	if v.Stream != u.m.Stream.Key() || (v.Released && confirm == "") {
		u.Fatalf("wrong recheck scope %+v", v)
	}
	return v
}

func (u *billTest) withholdACK() func() {
	u.Helper()
	key := u.m.Stream.Key()
	ack := u.one("SELECT last_ack FROM meter_stream WHERE stream_key=?", key).S("last_ack")
	if ack == "" {
		u.Fatal("expected a compact head")
	}
	u.exec("UPDATE meter_stream SET last_ack=NULL WHERE stream_key=?", key)
	return func() { u.exec("UPDATE meter_stream SET last_ack=? WHERE stream_key=?", ack, key) }
}

func TestReceiptRecheck(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 8))
	other := billSite(t, "nftables", "1", 1, 1, 15, u.at)
	key := u.m.Stream.Key()
	dir := t.TempDir()
	old := &ReceiptRotation{paused: true}
	p := u.managedSeries(old, 1, 128, wire.Position{})
	other.managedSeries(old, 1, 2, wire.Position{})
	restore, restoreOther := u.withholdACK(), other.withholdACK()
	r := OpenReceiptRotation(dir, "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	if v := u.review(r, ""); v.Problem == "" || v.Confirmation != "" || v.Reason == "" {
		t.Fatal("unrepaired", v)
	}
	restore()
	restoreOther()
	u.ok(r.SetPaused(false))
	r = OpenReceiptRotation(dir, "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	if v := u.sweep(r, false, 2); v.Deleted != 0 || v.Blocked != 1 {
		t.Fatal("restart cleared block", v)
	}
	review := u.review(r, "")
	if !wire.IsDigest(review.Confirmation) || review.LastSeq != 128 {
		t.Fatal(review)
	}
	if _, err := r.Recheck(u.ctx, u.db, other.m.Stream.Key(), review.Confirmation); err == nil {
		t.Fatal("cross-stream confirmation")
	}
	restore = u.withholdACK()
	if _, err := r.Recheck(u.ctx, u.db, key, review.Confirmation); err == nil {
		t.Fatal("did not revalidate under lock")
	}
	restore()
	last := u.managedSeries(r, 129, 129, p.RawEnd)
	if v := u.sweep(r, true, 2); v.Eligible != 0 || v.Blocked != 1 {
		t.Fatal("preview or posting cleared block", v)
	}
	u.ok(r.SetPaused(true))
	if v := u.review(r, review.Confirmation); !v.Released || v.LastSeq != 129 || r.Status().State != "paused" {
		t.Fatal("wrong release", v)
	}
	u.countReceipts(129)
	if u.review(r, review.Confirmation).Released || u.review(r, "").Confirmation != "" {
		t.Fatal("repeated release")
	}
	u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND seq=0 AND subject_kind='receipt_pin'", key)
	u.ok(r.SetPaused(false))
	if v := u.sweep(r, false, 2); v.Deleted != 64 || v.Blocked != 0 {
		t.Fatal(v)
	}
	u.countReceipts(65)
	if v := other.sweep(r, false, 2); v.Blocked != 1 || v.Deleted != 0 {
		t.Fatal("other stream affected", v)
	}
	other.countReceipts(2)
	// A pre-fix single-tariff marker can be lifted without inferring a boundary.
	oldMarker := receiptGuard{Stream: other.m.Stream.Key(), Blocked: "legacy head inconsistent"}
	body, err := json.Marshal(oldMarker)
	u.ok(err)
	u.exec("UPDATE billing_adjustment SET evidence=?,digest=? WHERE stream_key=? AND seq=0 AND subject_kind='receipt_pin'", string(body), wire.Fingerprint("receipt-guard", oldMarker), oldMarker.Stream)
	v := other.review(r, "")
	if !wire.IsDigest(v.Confirmation) || !other.review(r, v.Confirmation).Released {
		t.Fatal(v)
	}
	u.send(last, last.DueAt)
	u.totals(129*1536, 129*1536, 129*1536)
	u.eq(129*1536, "SELECT SUM(flow) FROM statistics_flow WHERE user_id=?", u.uid)
	other.totals(3072, 3072, 3072)
}

func TestReceiptRecheckPrices(t *testing.T) {
	u := billSite(t, "nftables", "1", 1, 1, 15, date(5, 10))
	dir, key := t.TempDir(), u.m.Stream.Key()
	p := u.series(1, 5, wire.Position{})[4]
	u.plan("change", "1", "1.5")
	_, pending, e := Prices(u.ctx, u.db, u.m)
	u.ok(e)
	cut := wire.PricePoint{Change: pending[0], At: p.DueAt, Base: p.RawEnd}
	u.tx(func(tx *sql.Tx) error { return ApplyPrice(u.ctx, tx, cut) })
	u.p = cut.Change.Price(cut.Base)
	// The old writer stopped at #5. The closed tariff has lost its cut.
	u.exec("UPDATE meter_price SET end_d=NULL WHERE stream_key=? AND state='closed'", key)
	r := OpenReceiptRotation(dir, "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	if v := u.review(r, ""); v.Problem == "" || v.Confirmation != "" {
		t.Fatal(v)
	}
	u.exec("UPDATE meter_price SET end_d=? WHERE stream_key=? AND state='closed'", cut.Base.D, key)
	v := u.review(r, "")
	if v.LegacyUntil != 5 || !wire.IsDigest(v.Confirmation) {
		t.Fatal(v)
	}
	p = u.managedSeries(r, 6, 10, p.RawEnd)
	u.ok(r.BeforeRollback(u.ctx, u.db))
	p = u.managedSeries(r, 11, 13, p.RawEnd)
	r = OpenReceiptRotation(dir, "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	if _, err := r.Recheck(u.ctx, u.db, key, v.Confirmation); err == nil {
		t.Fatal("accepted old scope")
	}
	u.ok(r.SetPaused(false))
	u.managedSeries(r, 14, 128, p.RawEnd)
	v = u.review(r, "")
	if v.LegacyUntil != 5 || len(v.Reverted) != 1 || v.Reverted[0] != [2]int64{10, 13} {
		t.Fatal(v)
	}
	if !u.review(r, v.Confirmation).Released || u.review(r, "").LegacyUntil != 5 {
		t.Fatal("release widened interval")
	}
	if scan := u.sweep(r, false, 5); scan.Legacy != 8 || scan.Deleted != 56 {
		t.Fatal(scan)
	}
	u.eq(8, "SELECT COUNT(*) FROM meter_receipt WHERE stream_key=? AND (seq<=5 OR seq BETWEEN 11 AND 13)", key)
	u.countReceipts(72)
	// A marker made before the recheck feature has no old-writer boundary.
	old := receiptGuard{Stream: key, Blocked: "legacy prices inconsistent"}
	body, e := json.Marshal(old)
	u.ok(e)
	u.exec("UPDATE billing_adjustment SET evidence=?,digest=? WHERE stream_key=? AND seq=0 AND subject_kind='receipt_pin'", string(body), wire.Fingerprint("receipt-guard", old), key)
	if v = u.review(r, ""); v.Problem == "" || v.Confirmation != "" {
		t.Fatal("invented multi-rate boundary", v)
	}
	u.exec("UPDATE billing_adjustment SET digest='corrupt' WHERE stream_key=? AND seq=0 AND subject_kind='receipt_pin'", key)
	if v = u.review(r, ""); v.Problem == "" || v.Confirmation != "" || v.Reason != "invalid guard" {
		t.Fatal(v)
	}
}

func TestReceiptRecheckRecovery(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 6))
	key := u.m.Stream.Key()
	p := u.series(1, 2, wire.Position{})[1]
	g := wire.MeterGap{Stream: u.m.Stream, BindingID: u.m.BindingID, LastTrusted: p.RawEnd, LastACK: 1, LastAt: p.DueAt, Missing: "verify", Available: "checkpoint"}
	u.tx(func(tx *sql.Tx) error { return ReportGap(u.ctx, tx, u.m, g, p.DueAt+1000) })
	proof := wire.Continuity{Stream: g.Stream, BindingID: g.BindingID, ResourceID: u.m.ResourceID, Generation: u.m.Generation, OriginRef: u.m.OriginRef, Trusted: p.RawEnd, Reported: p.RawEnd, At: p.DueAt + 2000, Source: "original-checkpoint", Evidence: p.Digest}
	u.tx(func(tx *sql.Tx) error { return RestoreContinuity(u.ctx, tx, u.m, proof, proof.At) })
	end := u.terminal(3, 3, proof.At+1000, p.RawEnd)
	u.send(end, end.DueAt)
	u.exec("DELETE FROM billing_adjustment WHERE stream_key=? AND subject_kind='receipt_pin'", key)
	original := u.one("SELECT evidence FROM billing_adjustment WHERE stream_key=? AND subject_kind='recovery'", key).S("evidence")
	u.exec("UPDATE billing_adjustment SET evidence='{}' WHERE stream_key=? AND subject_kind='recovery'", key)
	r := OpenReceiptRotation(t.TempDir(), "lab", false)
	u.ok(r.PrepareLegacy(u.ctx, u.db))
	if v := u.review(r, ""); v.Problem == "" || v.Confirmation != "" {
		t.Fatal("broken recovery", v)
	}
	u.exec("UPDATE billing_adjustment SET evidence=? WHERE stream_key=? AND subject_kind='recovery'", original, key)
	// The node's last ACK points to #1, one behind the posted cursor.
	body := u.one("SELECT result_json FROM meter_receipt WHERE stream_key=? AND seq=1", key).S("result_json")
	u.exec("UPDATE meter_receipt SET result_json='{}' WHERE stream_key=? AND seq=1", key)
	if v := u.review(r, ""); v.Problem == "" || v.Confirmation != "" {
		t.Fatal("bad reference", v)
	}
	u.exec("UPDATE meter_receipt SET result_json=? WHERE stream_key=? AND seq=1", body, key)
	v := u.review(r, "")
	if v.Pins != 1 || v.Confirmation == "" {
		t.Fatal(v)
	}
	const pins = "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND seq=1 AND subject_kind='receipt_pin'"
	u.eq(0, pins, key)
	if !u.review(r, v.Confirmation).Released {
		t.Fatal("recheck failed")
	}
	u.eq(1, pins, key)
	u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND subject_kind='recovery' AND evidence=?", key, original)
	u.ok(r.SetPaused(false))
	if s := u.sweep(r, false, 2); s.Linked != 1 || s.Deleted != 0 || s.Blocked != 0 {
		t.Fatal(s)
	}
	u.countReceipts(3)
	u.send(end, end.DueAt)
	u.totals(3072, 3072, 3072)
}

func TestReceiptRecheckPriceRestore(t *testing.T) {
	for _, later := range []bool{false, true} {
		name := "stale pricing revision"
		if later {
			name = "tariff changed after block"
		}
		t.Run(name, func(t *testing.T) {
			u := billSite(t, "gost", "1", 1, 1, 15, date(5, 6))
			key := u.m.Stream.Key()
			p := u.series(1, 5, wire.Position{})[4]
			r := OpenReceiptRotation(t.TempDir(), "lab", false)
			if later {
				restore := u.withholdACK()
				u.ok(r.PrepareLegacy(u.ctx, u.db))
				restore()
			}
			u.plan("change", "1", "1.5")
			_, pending, err := Prices(u.ctx, u.db, u.m)
			u.ok(err)
			change := wire.PricePoint{Change: pending[0], At: p.DueAt, Base: p.RawEnd}
			u.tx(func(tx *sql.Tx) error { return ApplyPrice(u.ctx, tx, change) })
			u.p = change.Change.Price(change.Base)
			u.managedSeries(&ReceiptRotation{paused: true}, 6, 10, p.RawEnd)
			if later {
				if v := u.review(r, ""); v.Confirmation == "" || v.LegacyUntil != 0 {
					t.Fatal("single tariff reclassified", v)
				}
				return
			}
			u.exec("UPDATE meter_stream SET pricing_rev=1 WHERE stream_key=?", key)
			u.ok(r.PrepareLegacy(u.ctx, u.db))
			if v := u.review(r, ""); v.Problem == "" || v.Confirmation != "" {
				t.Fatal(v)
			}
			u.exec("UPDATE meter_stream SET pricing_rev=2 WHERE stream_key=?", key)
			v := u.review(r, "")
			if v.LegacyUntil != 10 || v.Confirmation == "" {
				t.Fatal("lost mixed-price prefix", v)
			}
			u.exec("DELETE FROM meter_receipt WHERE stream_key=? AND seq=3", key)
			if _, err := r.Recheck(u.ctx, u.db, key, v.Confirmation); err == nil {
				t.Fatal("incomplete protected interval accepted")
			}
		})
	}
}
