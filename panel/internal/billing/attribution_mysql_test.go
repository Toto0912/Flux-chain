//go:build dbtest

package billing

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestSettlementDBCalendar(t *testing.T) {
	at := date(3, 21)
	apr := date(4, 1)
	next := date(4, 15)
	for _, side := range []string{User, Grant} {
		t.Run(side, func(t *testing.T) {
			a, b := int64(1), int64(28)
			if side == Grant {
				a, b = b, a
			}
			// The control account has a separate reset date and retains the old charge.
			u := billSite(t, "nftables", "1", 1, a, b, at)
			id := u.uid
			if side == Grant {
				id = u.gid
			}
			p := u.pack(apr-5000, wire.Position{}, 1, 1, wire.Position{D: 20 * mb})
			u.send(p, apr+10)
			u.send(p, apr+210)
			if side == User {
				u.totals(0, 20*mb, 20*mb)
			} else {
				u.totals(20*mb, 0, 20*mb)
			}
			u.eq(20*mb, "SELECT in_flow FROM billing_period WHERE subject_kind=? AND subject_id=? AND period_id=?", side, id, at)
			u.ledger(date(4, 2), func(l *Ledger, g Row) error {
				target := l.Owner
				if side == Grant {
					target = g
				}
				return l.Apply(target, Row{"in_flow": 12345678}, false)
			})
			u.ledger(date(4, 10), func(l *Ledger, g Row) error {
				target := l.Owner
				if side == Grant {
					target = g
				}
				v := int64(15)
				return l.Settle(target, &v)
			})
			u.eq(apr, "SELECT period_id FROM billing_balance_state WHERE subject_kind=? AND subject_id=? AND next_reset_at=? AND reset_epoch=0", side, id, next)
			u.eq(12345678, "SELECT in_flow FROM billing_period WHERE subject_kind=? AND subject_id=? AND period_id=?", side, id, apr)
			late := u.pack(next-5000, p.RawEnd, 2, 2, wire.Position{D: 2 * mb})
			u.m.Stream.StreamID = wire.ID()
			u.m.BindingID = wire.ID()
			u.m.Generation++
			u.at = date(4, 12)
			u.register(u.m, u.p)
			first := u.pack(next, wire.Position{}, 1, 1, wire.Position{D: mb})
			results := make(chan error, 5)
			for i := 0; i < 5; i++ {
				go func(n int) {
					if n < 2 {
						v, e := Settle(u.ctx, u.db, u.m.Stream.Site, first, next+5500)
						if e == nil && v.ACK == nil {
							e = ErrInvalid
						}
						results <- e
						return
					}
					results <- u.db.Tx(u.ctx, func(tx *sql.Tx) error {
						l, e := Lock(u.ctx, tx, u.uid)
						if e != nil {
							return e
						}
						l.Now = time.UnixMilli(next)
						target := l.Owner
						if side == Grant {
							target, e = l.Grant(u.gid)
							if e != nil {
								return e
							}
						}
						return l.Settle(target, nil)
					})
				}(i)
			}
			for range 5 {
				u.ok(<-results)
			}
			u.send(late, next+6000)
			u.send(late, next+6100)
			if side == User {
				u.totals(mb, 23*mb, 23*mb)
			} else {
				u.totals(23*mb, mb, 23*mb)
			}
			u.eq(14442830, "SELECT in_flow FROM billing_period WHERE subject_kind=? AND subject_id=? AND period_id=?", side, id, apr)
			u.eq(mb, "SELECT in_flow FROM billing_period WHERE subject_kind=? AND subject_id=? AND period_id=?", side, id, next)
			u.eq(2, "SELECT COUNT(*) FROM billing_period WHERE subject_kind=? AND subject_id=? AND period_id>=?", side, id, apr)
			t.Logf("Shanghai starts %d and %d; late old=14442830 new=1048576 control and rule delta=3145728", apr, next)
		})
	}
	for day := int64(28); day <= 31; day++ {
		if store.NextBoundary(date(2, 1), day) != date(2, 28) || store.NextBoundary(date(2, 28), day) != date(3, int(day)) {
			t.Fatal("month clamping", day)
		}
	}
}
func TestSettlementDBManual(t *testing.T) {
	at := date(5, 4)
	for _, engine := range []string{"gost", "nftables"} {
		for _, side := range []string{User, Grant} {
			for _, first := range []uint64{8, 4} {
				for _, test := range []string{"exact", "approve", "uncertain", "multiple"} {
					t.Run(fmt.Sprintf("%s-%s-%d-%s", engine, side, first, test), func(t *testing.T) {
						u := billSite(t, engine, "1", 1, 1, 15, at)
						p := u.pack(at+1000, wire.Position{}, 1, 1, wire.Position{D: first * mb}, wire.Position{D: 2 * mb}, wire.Position{D: (12 - first) * mb})
						if test == "uncertain" {
							for i := range p.Samples {
								p.Samples[i].UncertaintyMS = 3500
							}
							p.Digest = p.Sum()
						}
						times := []int64{at + 1000, at + 8000}
						if test == "multiple" {
							times = append(times, at+9000)
						}
						for i, clearAt := range times {
							u.ledger(clearAt, func(l *Ledger, g Row) error {
								target := l.Owner
								if side == Grant {
									target = g
								}
								var cuts []ObservedCut
								if i == 1 && test == "exact" {
									user, err := l.stateFor(l.Owner)
									if err != nil {
										return err
									}
									grant, err := l.stateFor(g)
									if err != nil {
										return err
									}
									cuts = []ObservedCut{{Meter: u.m, Point: wire.ClearPoint{Stream: u.m.Stream, BindingID: u.m.BindingID, At: clearAt, User: period(user), Grant: period(grant), Raw: wire.Position{D: (first + 1) * mb}}}}
								}
								return l.Clear(target, 1, cuts)
							})
						}
						key := u.m.Stream.Key()
						after := int64(12-first) * mb
						if test == "exact" {
							after += mb
						} else {
							u.wait(p, at+20000)
							u.wait(p, at+20001)
							u.totals(0, 0, 0)
							u.eq(0, "SELECT last_seq FROM meter_stream WHERE stream_key=?", key)
							if test != "approve" {
								u.eq(0, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND state='review'", key)
								n := int64(1)
								if test == "uncertain" {
									n = 3
								}
								u.eq(n, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND state='unresolved'", key)
								return
							}
							r := u.one("SELECT * FROM billing_adjustment WHERE stream_key=? AND state='review'", key)
							var v Review
							u.ok(wire.Strict([]byte(r.S("evidence")), &v))
							if !v.Eligible || v.Segment != 2 || v.SubjectKind != side || v.Stamp.ResetEpoch != 2 || v.Amount.D != 2*mb || v.EffectiveAt != at+8000 || v.After.D != (first+2)*mb {
								t.Fatalf("review %+v", v)
							}
							wrong := v
							wrong.After.D += 1
							if Approve(u.ctx, u.db, u.uid, v, "member", at+25000) == nil || Approve(u.ctx, u.db, 1, wrong, "stale", at+25000) == nil || Approve(u.ctx, u.db, 1, v, "", at+25000) == nil {
								t.Fatal("bad approval")
							}
							u.ok(Approve(u.ctx, u.db, 1, v, "按首个连续采样点核定", at+25000))
							u.ok(Approve(u.ctx, u.db, 1, v, "按首个连续采样点核定", at+29000))
							u.totals(0, 0, 0)
							u.eq(1, "SELECT actor_id FROM billing_adjustment WHERE stream_key=? AND state='approved' AND reason<>'' AND confirmed_at=?", key, at+25000)
						}
						ack := u.send(p, at+30000)
						if ack != u.send(p, at+32000) {
							t.Fatal("review duplicate")
						}
						if side == User {
							u.totals(after, 14*mb, 14*mb)
						} else {
							u.totals(14*mb, after, 14*mb)
						}
						u.eq(14*mb-after, "SELECT in_flow FROM billing_boundary WHERE subject_kind=? AND subject_id=? AND reset_epoch=2", side, map[string]int64{User: u.uid, Grant: u.gid}[side])
						q := u.pack(at+35000, p.RawEnd, 2, 4, wire.Position{U: 100})
						u.send(q, at+40000)
						u.eq(14*mb+100, "SELECT in_flow+out_flow FROM forward WHERE id=?", u.fid)
					})
				}
			}
		}
	}
	// A natural reset has no discretionary point even for a single interval.
	u := billSite(t, "nftables", "1", 1, 1, 15, at)
	cut := date(6, 1)
	p := u.pack(cut-2000, wire.Position{}, 1, 1, wire.Position{D: mb})
	u.wait(p, cut+4000)
	u.eq(1, "SELECT count(*) FROM billing_adjustment WHERE stream_key=? AND state='unresolved'", u.m.Stream.Key())
}

func TestSettlementDBBoundaryReview(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		for _, manual := range []bool{false, true} {
			at, cut := date(3, 21), date(4, 1)
			u := billSite(t, engine, "1", 1, 1, 15, at)
			offset := 4800
			if manual {
				cut = date(3, 26)
				offset = 4960
			}
			p := u.pack(cut-int64(offset), wire.Position{}, 1, 1, wire.Position{D: 4096})
			p.Samples[0].UncertaintyMS = 80
			p.Digest = p.Sum()
			if manual {
				u.ledger(cut, func(l *Ledger, _ Row) error { return l.Clear(l.Owner, 1, nil) })
			}
			u.wait(p, cut+5000)
			key := u.m.Stream.Key()
			row := u.one("SELECT evidence FROM billing_adjustment WHERE stream_key=? AND state='unresolved'", key)
			var v Review
			u.ok(wire.Strict([]byte(row.S("evidence")), &v))
			if v.Eligible || Approve(u.ctx, u.db, 1, v, "普通清零", cut+6000) == nil || AttributeBefore(u.ctx, u.db, u.uid, v, "无权限", cut+6000) == nil {
				t.Fatal("unsafe approval")
			}
			for j := 0; j < 2; j++ {
				u.ok(AttributeBefore(u.ctx, u.db, 1, v, "已核实原始记录", cut+7000))
			}
			u.eq(0, "SELECT last_seq FROM meter_stream WHERE stream_key=?", key)
			ack := u.send(p, cut+10000)
			if ack != u.send(p, cut+11000) {
				t.Fatal("duplicate")
			}
			u.totals(0, 4096, 4096)
			u.send(u.pack(cut+12000, p.RawEnd, 2, 2, wire.Position{U: 100}), cut+20000)
			u.eq(4196, "SELECT in_flow+out_flow FROM forward WHERE id=?", u.fid)
		}
	}
}

func TestSettlementDBGapBoundaryReview(t *testing.T) {
	for _, kind := range []string{"missing-end", "pre-gap", "permanent"} {
		at, cut := date(3, 21), date(4, 1)
		u := billSite(t, "gost", "1", 1, 1, 15, at)
		p := u.pack(cut-4800, wire.Position{}, 1, 1, wire.Position{D: 4096})
		p.Samples[0].UncertaintyMS = 80
		p.Digest = p.Sum()
		switch kind {
		case "missing-end":
			u.exec("DELETE FROM forward WHERE id=?", u.fid)
			u.tx(func(tx *sql.Tx) error { _, err := MissingEnd(u.ctx, tx, u.m, cut+4000); return err })
		case "pre-gap", "permanent":
			u.tx(func(tx *sql.Tx) error {
				return ReportGap(u.ctx, tx, u.m, wire.MeterGap{Stream: u.m.Stream, BindingID: u.m.BindingID, LastTrusted: p.RawEnd, LastAt: cut + 800, Missing: "counter lost", Permanent: kind == "permanent", Reason: "counter lost"}, cut+4000)
			})
		}
		u.wait(p, cut+5000)
		key := u.m.Stream.Key()
		row := u.one("SELECT evidence FROM billing_adjustment WHERE stream_key=? AND state='unresolved'", key)
		var v Review
		u.ok(wire.Strict([]byte(row.S("evidence")), &v))

		joined := u.one("SELECT m.*,r.seq,r.digest,r.result_json,r.final_flag,f.id AS live_forward FROM meter_stream m JOIN meter_receipt r ON r.stream_key=m.stream_key AND r.seq=m.last_seq+1 LEFT JOIN forward f ON f.id=m.owner_id WHERE m.stream_key=?", key)
		if ReviewableGap(joined) != (kind != "permanent") {
			t.Fatal(kind, "listing does not match review eligibility")
		}
		err := AttributeBefore(u.ctx, u.db, 1, v, "已核实原始记录", cut+7000)
		if kind == "permanent" {
			if err == nil {
				t.Fatal("permanent gap approved")
			}
			u.eq(0, "SELECT last_seq FROM meter_stream WHERE stream_key=?", key)
			continue
		}
		u.ok(err)
		ack := u.send(p, cut+9000)
		if ack != u.send(p, cut+10000) {
			t.Fatal("duplicate")
		}
		u.eq(1, "SELECT last_seq FROM meter_stream WHERE stream_key=? AND state='gap'", key)
		u.eq(4096, "SELECT charged_d FROM meter_stream WHERE stream_key=?", key)
		if kind == "missing-end" {
			end := u.pack(cut+11000, p.RawEnd, 2, 2)
			end.StreamFinal = true
			end.Stop = &wire.StopEvidence{StoppedAt: cut + 11001, Proof: "preserved", StepID: "delete", Final: p.RawEnd}
			end.Digest = end.Sum()
			u.send(end, cut+17000)
			u.eq(2, "SELECT last_seq FROM meter_stream WHERE stream_key=? AND state='ended'", key)
		}
	}
}

func TestSettlementDBClearClock(t *testing.T) {
	at := date(5, 4)
	u := billSite(t, "gost", "1", 1, 1, 1, at)
	for _, side := range []string{User, Grant} {
		id := u.uid
		if side == Grant {
			id = u.gid
		}
		clear := func(ms int64) error {
			return u.db.Tx(u.ctx, func(tx *sql.Tx) error {
				l, err := Lock(u.ctx, tx, u.uid)
				if err != nil {
					return err
				}
				l.Now = time.UnixMilli(ms)
				r := l.Owner
				if side == Grant {
					r, err = l.Grant(id)
					if err != nil {
						return err
					}
				}
				return l.Clear(r, 1, nil)
			})
		}
		for _, ms := range []int64{at + 3000, at + 3000, date(6, 1)} {
			u.ok(clear(ms))
			q := "SELECT reset_epoch,balance_rev,period_id FROM billing_balance_state WHERE subject_kind=? AND subject_id=?"
			before := u.one(q, side, id)
			if err := clear(ms - 1000); err != ErrResetClock {
				t.Fatalf("%s reset after clock regression: %v", side, err)
			}
			after := u.one(q, side, id)
			for _, k := range []string{"reset_epoch", "balance_rev", "period_id"} {
				if before.I(k) != after.I(k) {
					t.Fatalf("failed clear changed %s", k)
				}
			}
		}
		u.eq(3, "SELECT count(*) FROM billing_boundary WHERE subject_kind=? AND subject_id=?", side, id)
	}
}
