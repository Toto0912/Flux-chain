//go:build dbtest

package billing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const mb = 1 << 20

type billTest struct {
	*testing.T
	ctx                    context.Context
	db                     *store.DB
	m                      wire.Meter
	p                      wire.Price
	uid, gid, tid, fid, at int64
}

func (u *billTest) ok(e error) {
	u.Helper()
	if e != nil {
		u.Fatal(e)
	}
}
func (u *billTest) exec(q string, a ...any) {
	u.Helper()
	_, e := u.db.ExecContext(u.ctx, q, a...)
	u.ok(e)
}
func (u *billTest) one(q string, a ...any) Row {
	u.Helper()
	r, e := store.One(u.ctx, u.db, q, a...)
	u.ok(e)
	return r
}
func (u *billTest) eq(want int64, q string, args ...any) {
	u.Helper()
	v, e := store.Scalar(u.ctx, u.db, q, args...)
	u.ok(e)
	if v != want {
		u.Fatalf("received %d, want %d: %s", v, want, q)
	}
}
func (u *billTest) tx(f func(*sql.Tx) error) { u.Helper(); u.ok(u.db.Tx(u.ctx, f)) }
func (u *billTest) ledger(at int64, fn func(*Ledger, Row) error) {
	u.Helper()
	u.tx(func(tx *sql.Tx) error {
		l, e := Lock(u.ctx, tx, u.uid)
		if e != nil {
			return e
		}
		l.Now = time.UnixMilli(at)
		g, e := l.Grant(u.gid)
		if e != nil {
			return e
		}
		return fn(l, g)
	})
}
func date(m time.Month, d int) int64 { return time.Date(2026, m, d, 0, 0, 0, 0, Zone).UnixMilli() }
func billSite(t *testing.T, engine, rate string, mode, day, grantDay, at int64, protocol ...string) *billTest {
	t.Helper()
	if os.Getenv("FC_DISPOSABLE_DB") != "1" {
		t.Fatal("disposable database required")
	}
	ctx := context.Background()
	cfg, e := settings.Load()
	if e != nil || cfg.Name != "fc2_test_http" {
		t.Fatal("use the disposable database in tests/e2e/verify-mysql.sh")
	}
	cfg.Name = "fc2_test_billing"
	db, e := store.Open(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { db.Close() })
	u := &billTest{T: t, ctx: ctx, db: db, at: at}
	name := wire.ID()
	u.tid, e = store.Insert(ctx, db, "tunnel", Row{"name": name, "type": 2, "in_node_id": 1, "out_node_id": 2, "in_ip": "127.0.0.1", "out_ip": "127.0.0.2", "traffic_ratio": rate, "flow": mode, "created_time": at, "updated_time": at, "status": 1})
	u.ok(e)
	u.tx(func(tx *sql.Tx) error {
		u.uid, e = CreateSubject(ctx, tx, Row{"user": name, "pwd": "!fixture", "role_id": 1, "exp_time": at + 365*Day, "flow": 10, "flow_reset_time": day, "num": 100, "created_time": at, "status": 1}, at)
		if e != nil {
			return e
		}
		u.gid, e = CreateSubject(ctx, tx, Row{"user_id": u.uid, "tunnel_id": u.tid, "exp_time": at + 365*Day, "flow": 10, "flow_reset_time": grantDay, "num": 100, "status": 1}, at)
		if e != nil {
			return e
		}
		u.fid, e = store.Insert(ctx, tx, "forward", Row{"user_id": u.uid, "user_name": name, "name": "db", "tunnel_id": u.tid, "in_port": 1234, "remote_addr": "127.0.0.1:1235", "created_time": at, "updated_time": at, "status": 1})
		return e
	})
	u.m = wire.Meter{Stream: wire.StreamKey{Site: wire.Site{InstallationID: "lab", NodeID: 1, InstanceID: "n1"}, StreamID: name, MeterEpoch: 1}, Owner: wire.Owner{OwnerKind: "forward", OwnerID: u.fid}, Generation: 1, BindingID: name, ResourceID: "entry", ServiceName: fmt.Sprintf("%d_%d_%d_tcp", u.fid, u.uid, u.gid), UserID: u.uid, GrantID: u.gid, TunnelID: u.tid, Engine: engine, OriginRef: "fresh", MeterBasis: "gost_payload"}
	if engine == "nftables" {
		u.m.MeterBasis = "nft_ip_bytes"
	}
	u.p = wire.Price{PricingRev: 1, Ratio: rate, FlowMode: mode}
	if len(protocol) != 0 {
		u.m.ServiceName = fmt.Sprintf("%d_%d_%d_%s", u.fid, u.uid, u.gid, protocol[0])
	}
	u.register(u.m, u.p)
	return u
}
func (u *billTest) register(m wire.Meter, p wire.Price) {
	u.Helper()
	u.tx(func(tx *sql.Tx) error { return Register(u.ctx, tx, m, p, u.at) })
}
func (u *billTest) wallet() wire.Wallet {
	u.Helper()
	w, e := Snapshot(u.ctx, u.db, u.m.Stream.Site, u.uid, 128*mb)
	u.ok(e)
	return w
}
func (u *billTest) pack(start int64, startPos wire.Position, seq, first int64, sizes ...wire.Position) wire.Settlement {
	w := u.wallet()
	g, _ := w.Grant(u.gid)
	p := wire.Settlement{Meter: u.m, Price: u.p, Seq: seq, PolicyEpoch: 1, RawStart: startPos, RawEnd: startPos, DueAt: start + 5000, UserPeriod: w.UserBalance.Period, GrantPeriod: &g.Period}
	for i, n := range sizes {
		p.RawEnd, _ = p.RawEnd.Plus(n)
		if u.m.Engine == "nftables" {
			n = p.RawEnd
		}
		p.Samples = append(p.Samples, wire.MeterSample{Order: first + int64(i), Raw: n, StartAt: start, EndAt: start + 5000})
		start += 5000
	}
	p.Digest = p.Sum()
	return p
}
func (u *billTest) send(p wire.Settlement, at int64) wire.SettlementACK {
	u.Helper()
	r, e := Settle(u.ctx, u.db, p.Meter.Stream.Site, p, at)
	u.ok(e)
	if r.ACK == nil || !r.ACK.Matches(p) {
		u.Fatalf("no ACK: %s seq %d", r.Reason, p.Seq)
	}
	return *r.ACK
}
func (u *billTest) reject(p wire.Settlement, at int64) {
	u.Helper()
	p.Digest = p.Sum()
	r, e := Settle(u.ctx, u.db, p.Meter.Stream.Site, p, at)
	if e == nil || r.ACK != nil {
		u.Fatal("accepted conflict")
	}
}
func (u *billTest) wait(p wire.Settlement, at int64) {
	u.Helper()
	r, e := Settle(u.ctx, u.db, p.Meter.Stream.Site, p, at)
	u.ok(e)
	if r.ACK != nil || r.Reason == "" {
		u.Fatalf("missing pending result: %+v", r)
	}
}
func (u *billTest) totals(user, grant, rule int64) {
	u.Helper()
	u.eq(user, "SELECT in_flow+out_flow FROM user WHERE id=?", u.uid)
	u.eq(grant, "SELECT in_flow+out_flow FROM user_tunnel WHERE id=?", u.gid)
	u.eq(rule, "SELECT in_flow+out_flow FROM forward WHERE id=?", u.fid)
}
func (u *billTest) confirmedEnd(want bool) {
	u.Helper()
	u.tx(func(tx *sql.Tx) error {
		got, err := ConfirmedEnd(u.ctx, tx, u.m)
		if err != nil || got != want {
			return fmt.Errorf("terminal confirmation got %t, want %t, error %v", got, want, err)
		}
		if want {
			wrong := u.m
			wrong.BindingID = wire.ID()
			if ok, err := ConfirmedEnd(u.ctx, tx, wrong); ok || !errors.Is(err, ErrOwnership) {
				return errors.New("a terminal record cannot retire another binding")
			}
		}
		return nil
	})
}
func TestSettlementDBDelivery(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		t.Run(engine, func(t *testing.T) {
			at := date(3, 21)
			u := billSite(t, engine, "1", 1, 1, 15, at)
			p := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: 128, U: 128})
			r, e := settle(u.ctx, u.db, u.m.Stream.Site, p, at+5000, func() error { return ErrRollback })
			if !errors.Is(e, ErrRollback) || r.ACK != nil {
				t.Fatalf("rollback %v", e)
			}
			u.totals(0, 0, 0)
			first := u.send(p, at+6000)
			again := u.send(p, at+8000)
			if first != again {
				t.Fatal("ACK changed")
			}
			u.totals(256, 256, 256)
			u.confirmedEnd(false)
			changed := p
			changed.UserPeriod.ResetEpoch++
			u.reject(changed, at+8000)
			changed = p
			changed.Meter.BindingID = "new"
			u.reject(changed, at+8000)
			changed = p
			changed.Seq += 2
			u.reject(changed, at+8000)
			changed = p
			changed.DueAt++
			u.reject(changed, at+8000)
			q := u.pack(at+6000, p.RawEnd, 2, 2)
			q.StreamFinal = true
			q.Stop = &wire.StopEvidence{StoppedAt: at + 6000, Proof: "closed", StepID: "delete", Final: p.RawEnd}
			q.Digest = q.Sum()
			if u.send(q, at+9000) != u.send(q, at+11000) {
				t.Fatal("terminal replay")
			}
			u.confirmedEnd(true)
			q.Stop.StepID = "wrong"
			u.reject(q, at+12000)
			u.reject(u.pack(at+10000, p.RawEnd, 3, 2, wire.Position{U: 1}), at+15000)
			if u.send(p, at+17000) != first {
				t.Fatal("lost prior receipt")
			}
			u.totals(256, 256, 256)
			u.eq(2, "SELECT last_seq FROM meter_stream WHERE stream_key=? AND state='ended'", u.m.Stream.Key())
			u.m.Stream.StreamID = wire.ID()
			u.m.BindingID = wire.ID()
			u.register(u.m, u.p)
			q = u.pack(at, wire.Position{}, 1, 1)
			q.StreamFinal = true
			q.Stop = &wire.StopEvidence{StoppedAt: at + 1, Proof: "aborted", StepID: "abort"}
			q.Digest = q.Sum()
			u.confirmedEnd(false)
			u.send(q, at+20000)
			u.confirmedEnd(true)
			u.totals(256, 256, 256)
		})
	}
}
func TestSettlementDBSnapshot(t *testing.T) {
	at := date(3, 21)
	u := billSite(t, "gost", "1", 1, 1, 15, at)
	u.ledger(at, func(l *Ledger, g Row) error { return l.Apply(l.Owner, Row{"in_flow": 10*GiB - 100*mb}, false) })
	p := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: 20 * mb})
	old, e := snapshot(u.ctx, u.db, u.m.Stream.Site, u.uid, 128*mb, func() { u.send(p, at+5000) })
	u.ok(e)
	cur := u.wallet()
	if old.UserBalance.RemainingBytes != 100*mb || old.Cursors[0].Seq != 0 || cur.UserBalance.RemainingBytes != 80*mb || cur.Cursors[0].Seq != 1 {
		t.Fatal("torn balance")
	}
	for _, w := range []wire.Wallet{old, cur} {
		for _, confirmed := range []bool{false, true} {
			q, e := decision.Available(w, []decision.Debt{{Stream: u.m.Stream, Seq: 1, Amount: 20 * mb, User: p.UserPeriod, Grant: p.GrantPeriod, Restricted: true, Confirmed: confirmed}})
			u.ok(e)
			if q.User != 80*mb || confirmed != (q.Unconfirmed == 0) || !confirmed && q.Unconfirmed != 20*mb {
				t.Fatalf("debt %+v", q)
			}
		}
	}
	u.ledger(at+10000, func(l *Ledger, g Row) error { return l.Apply(l.Owner, Row{"in_flow": 10*GiB - 70*mb}, false) })
	next := u.wallet()
	if next.UserBalance.RemainingBytes != 70*mb || decision.ValidReplacement(next, cur, nil) || !decision.ValidReplacement(cur, next, nil) {
		t.Fatal("balance reversed")
	}
}

func TestSettlementDBMissingHost(t *testing.T) {
	at := date(4, 8)
	u := billSite(t, "gost", "1", 1, 1, 15, at)
	p := u.pack(at, wire.Position{}, 1, 1, wire.Position{D: 1024, U: 512})
	terminal := u.pack(at+5000, p.RawEnd, 2, 2)
	terminal.StreamFinal = true
	terminal.Stop = &wire.StopEvidence{StoppedAt: at + 5001, Proof: "preserved", StepID: "delete", Final: p.RawEnd}
	terminal.Digest = terminal.Sum()
	u.exec("DELETE FROM forward WHERE id=?", u.fid)
	u.tx(func(tx *sql.Tx) error {
		_, err := MissingEnd(u.ctx, tx, u.m, at+6000)
		return err
	})
	key := u.m.Stream.Key()
	u.eq(1, "SELECT COUNT(*) FROM meter_stream WHERE stream_key=? AND state='gap' AND last_seq=0 AND cleanup_proof IS NULL", key)
	u.reject(terminal, at+6500)
	if u.send(p, at+7000) != u.send(p, at+8000) {
		t.Fatal("late original packet was not idempotent")
	}
	u.eq(1, "SELECT COUNT(*) FROM meter_stream WHERE stream_key=? AND state='gap' AND last_seq=1 AND cleanup_proof IS NULL", key)
	if u.send(terminal, at+9000) != u.send(terminal, at+10000) {
		t.Fatal("late terminal was not idempotent")
	}
	u.confirmedEnd(true)
	u.eq(1536, "SELECT in_flow+out_flow FROM user WHERE id=?", u.uid)
	u.eq(1536, "SELECT in_flow+out_flow FROM user_tunnel WHERE id=?", u.gid)
	u.eq(1, "SELECT COUNT(*) FROM billing_adjustment WHERE stream_key=? AND subject_kind='recovery' AND state='verified'", key)
}
