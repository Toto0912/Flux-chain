//go:build dbtest

package permission

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type lab struct {
	*testing.T
	ctx     context.Context
	db      *store.DB
	at      atomic.Int64
	run     *Runner
	mu      sync.Mutex
	seen    map[string]int
	stop    map[string]int64
	actions []wire.Authority
	send    func(int64, wire.Authority) bool
	offline atomic.Int64
}

func (l *lab) ok(e error) {
	l.Helper()
	if e != nil {
		l.Fatal(e)
	}
}
func (l *lab) exec(q string, args ...any) {
	l.Helper()
	_, e := l.db.ExecContext(l.ctx, q, args...)
	l.ok(e)
}
func (l *lab) tx(fn func(*sql.Tx) error) { l.Helper(); l.ok(l.db.Tx(l.ctx, fn)) }
func (l *lab) eq(n int64, q string, args ...any) {
	l.Helper()
	x, e := store.Scalar(l.ctx, l.db, q, args...)
	l.ok(e)
	if x != n {
		l.Fatalf("want %d got %d for %s", n, x, q)
	}
}
func site(node int64) wire.Site {
	return wire.Site{NodeID: node, InstanceID: fmt.Sprint("instance-", node), InstallationID: "lab"}
}
func (l *lab) restart() {
	l.run = &Runner{DB: l.db, Clock: l.at.Load, OnError: func(e error) { l.Logf("defer %v", e) },
		Connected: func(node int64) (wire.Site, string, bool) {
			return site(node), fmt.Sprint("s", node), node != l.offline.Load()
		},
		Ready: func(context.Context, int64, string, ...string) error { return nil },
		Send: func(ctx context.Context, id string, b wire.SyncAuthority) (wire.AuthorityReceipt, error) {
			if _, e := wire.SplitSync(b, 64); e != nil {
				return wire.AuthorityReceipt{}, e
			}
			res := wire.AuthorityReceipt{Site: b.Site, BatchID: b.Page.BatchID, Complete: true, SyncRev: b.Page.SyncRev}
			for _, v := range b.Items {
				if e := v.Validate(*b.Wallet); e != nil {
					return res, e
				}
				l.mu.Lock()
				l.seen[v.Step.CommandID]++
				l.actions = append(l.actions, v)
				l.mu.Unlock()
				end, e := v.Permit.Deadline(v.Scope, *b.Wallet)
				if e != nil {
					return res, e
				}
				x := wire.Applied{Scope: v.Scope, Step: v.Step, AppliedRev: v.Permit.AuthorityRev, AppliedUntil: end, Proof: "listener", Result: "APPLIED"}
				if l.send != nil && !l.send(b.Site.NodeID, v) {
					x.Result = "UNCONFIRMED"
				}
				res.Items = append(res.Items, x)
			}
			return res, nil
		},
		Restrict: func(ctx context.Context, id string, b wire.RestrictAuthority) (wire.AuthorityReceipt, error) {
			out := wire.AuthorityReceipt{Site: b.Site, Complete: true}
			for _, s := range b.Items {
				if !s.Valid() {
					return out, wire.ErrInvalid
				}
				l.mu.Lock()
				l.stop[s.Scope.Key()] = s.DenyRev
				l.mu.Unlock()
				out.Items = append(out.Items, wire.Applied{Scope: s.Scope, Step: s.Step, Result: "BLOCKED", AppliedRev: s.DenyRev, Proof: "stopped"})
			}
			return out, nil
		}}
}
func fixture(t *testing.T) *lab {
	if os.Getenv("FC_DISPOSABLE_DB") != "1" {
		t.Fatal("disposable MySQL required")
	}
	ctx := context.Background()
	cfg, e := settings.Load()
	if e != nil || cfg.Name != "fc2_test_http" {
		t.Fatal("use the disposable database in tests/e2e/verify-mysql.sh")
	}
	cfg.Name = "fc2_test_permission"
	db, e := store.Open(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	if n, err := store.Scalar(ctx, db, "SELECT COUNT(*) FROM authority_counter"); err != nil {
		t.Fatal(err)
	} else if n == 0 {
		if err = db.Tx(ctx, func(tx *sql.Tx) error { return store.InitializeAllocator(ctx, tx, "lab") }); err != nil {
			t.Fatal(err)
		}
	}
	l := &lab{T: t, ctx: ctx, db: db, seen: map[string]int{}, stop: map[string]int64{}}
	t.Cleanup(func() { l.run.Wait(); db.Close() })
	l.at.Store(time.Date(2026, 4, 10, 0, 0, 0, 0, billing.Zone).UnixMilli())
	l.restart()
	return l
}
func (l *lab) newRule(node int64, days ...int64) Target {
	t := Target{ModeEpoch: 1, Mode: wire.Autonomous, Purpose: "current", OpID: wire.ID()}
	at := l.at.Load()
	day, grant := int64(1), int64(15)
	if len(days) == 2 {
		day, grant = days[0], days[1]
	}
	l.tx(func(tx *sql.Tx) error {
		var e error
		t.UserID, e = billing.CreateSubject(l.ctx, tx, Row{"user": t.OpID, "pwd": "!test", "role_id": 1, "exp_time": at + 365*billing.Day, "flow": 1, "flow_reset_time": day, "num": 128, "created_time": at, "status": 1}, at)
		if e != nil {
			return e
		}
		t.TunnelID, e = store.Insert(l.ctx, tx, "tunnel", Row{"name": t.OpID, "in_node_id": node, "out_node_id": 2, "type": 2, "in_ip": "127.0.0.1", "out_ip": "127.0.0.2", "flow": 1, "traffic_ratio": "1", "created_time": at, "updated_time": at, "status": 1})
		if e != nil {
			return e
		}
		t.GrantID, e = billing.CreateSubject(l.ctx, tx, Row{"user_id": t.UserID, "tunnel_id": t.TunnelID, "flow": 5, "num": 128, "status": 1, "exp_time": at + 365*billing.Day, "flow_reset_time": grant}, at)
		return e
	})
	return l.extra(t, node)
}
func (l *lab) extra(t Target, node int64) Target {
	t.OpID = wire.ID()
	t.Required = nil
	l.tx(func(tx *sql.Tx) error {
		now := l.at.Load()
		id, e := store.InsertRule(l.ctx, tx, "forward", Row{"user_id": t.UserID, "user_name": "user", "name": t.OpID, "tunnel_id": t.TunnelID, "in_port": 12000 + t.UserID, "remote_addr": "127.0.0.1:1235", "created_time": now, "updated_time": now, "status": 1, "confirmed_rev": 1, "desired_rev": 1}, now)
		if e != nil {
			return e
		}
		o := wire.Owner{OwnerKind: "forward", OwnerID: id}
		epoch, e := Intent(l.ctx, tx, o, Enabled, "created", now)
		if e != nil {
			return e
		}
		a, _ := testkit.Sample()
		t.Scope = a.Scope
		t.Scope.Owner = o
		t.Scope.PolicyEpoch = epoch
		t.Scope.Object.Site = site(node)
		t.Price = a.Price
		t.Meters = a.Meters
		m := &t.Meters[0]
		m.UserID = t.UserID
		m.GrantID = t.GrantID
		m.TunnelID = t.TunnelID
		m.Stream.Site = site(node)
		m.Owner = o
		m.ServiceName = fmt.Sprintf("%d_%d_%d_tcp", id, t.UserID, t.GrantID)
		m.BindingID = wire.ID()
		m.Stream.StreamID = wire.ID()
		m.ResourceID = m.ServiceName
		t.Scope.Object.ResourceID = m.ServiceName
		return billing.Register(l.ctx, tx, *m, t.Price, now)
	})
	return t
}
func (l *lab) publish(ts ...Target) {
	l.Helper()
	l.tx(func(tx *sql.Tx) error {
		plan := control.Plan{ID: ts[0].OpID, Owner: ts[0].Scope.Owner, Digest: wire.Fingerprint("fixture", ts[0].Scope), Purpose: "initial"}
		for _, v := range ts {
			plan.Members = append(plan.Members, control.Allow(v.Scope, v.OpID, wire.Autonomous, wire.Online, wire.Candidate))
		}
		if _, e := control.BeginIntent(l.ctx, tx, plan, l.at.Load()); e != nil {
			return e
		}
		return Publish(l.ctx, tx, ts, "initial", l.at.Load())
	})
}
func (l *lab) tick(deny bool) { l.Helper(); l.ok(l.run.Tick(l.ctx, deny)); l.run.Wait() }
func (l *lab) intent(t Target, mode string) {
	l.Helper()
	l.tx(func(tx *sql.Tx) error { _, e := Intent(l.ctx, tx, t.Scope.Owner, mode, mode, l.at.Load()); return e })
}
func (l *lab) deadline(t Target, end int64) {
	l.Helper()
	l.eq(end, "SELECT applied_until FROM resource_authority WHERE scope_key=?", Key(t.Scope))
}
func (l *lab) touch(t Target) {
	l.tx(func(tx *sql.Tx) error {
		return billing.QueueOwner(l.ctx, tx, "forward", t.Scope.Owner.OwnerID, "manual", false, l.at.Load())
	})
}
func endpoint(t Target, node int64, role string) Target {
	t.Scope.Object.Site = site(node)
	t.Meters = nil
	t.Scope.Object.Role = role
	t.Scope.Object.ResourceID += role
	t.Required = nil
	return t
}
func TestPermissionDBPartial(t *testing.T) {
	l := fixture(t)
	x := l.newRule(1)
	y := l.newRule(3)
	second := endpoint(x, 1, "peer")
	out := endpoint(x, 2, "exit")
	l.publish(x, second, out)
	l.publish(y)
	var lost string
	l.send = func(n int64, v wire.Authority) bool {
		if v.Scope == second.Scope {
			lost = v.Step.CommandID
			return false
		}
		return true
	}
	l.tick(false)
	if lost == "" {
		t.Fatal("not sent")
	}
	l.eq(3, "SELECT COUNT(*) FROM resource_step WHERE op_id IN (?,?) AND state='applied'", x.OpID, y.OpID)
	l.restart()
	l.send = nil
	l.at.Add(1200)
	l.tick(false)
	if l.seen[lost] != 2 || len(l.actions) != 5 {
		t.Fatal(l.seen)
	}
	l.deadline(x, l.at.Load()-1200+21600000)
	l.intent(x, Paused)
	l.touch(x)
	l.restart()
	l.tick(true)
	l.tick(false)
	if len(l.stop) != 3 || len(l.actions) != 5 {
		t.Fatal(l.stop, l.actions)
	}
	l.deadline(x, 0)
	l.deadline(y, l.at.Load()-1200+21600000)
	l.intent(x, Deleted)
	l.restart()
	l.tick(true)
	l.eq(2, "SELECT COUNT(*) FROM node_authority_sync WHERE scope_id=? AND state='blocked' AND deny_rev=applied_rev", x.Scope.Owner.OwnerID)
	t.Log("D02 two accounts three nodes, one redelivery with original step, old and candidate denials acknowledged")
}
func TestPermissionDBSlow(t *testing.T) {
	l := fixture(t)
	a := l.newRule(4)
	b := l.extra(a, 4)
	z := endpoint(a, 5, "exit")
	a.Required = []wire.Scope{z.Scope}
	other := l.newRule(6)
	l.publish(a, z)
	l.publish(b)
	l.publish(other)
	started, release := make(chan struct{}), make(chan struct{})
	l.send = func(n int64, v wire.Authority) bool {
		if n == 5 {
			close(started)
			<-release
		}
		return true
	}
	l.ok(l.run.Tick(l.ctx, false))
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("slow member not reached")
	}
	since := time.Now()
	l.intent(a, Disabled)
	l.intent(other, Paused)
	lock := time.Since(since)
	l.ok(l.run.Tick(l.ctx, true))
	count := 0
	for time.Since(since) < 4*time.Second {
		l.mu.Lock()
		count = len(l.stop)
		l.mu.Unlock()
		if count == 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	l.run.Wait()
	if count != 3 {
		t.Fatal("restrictions waited on slow read", count)
	}
	l.deadline(z, 0)
	l.deadline(a, 0)
	l.deadline(b, l.at.Load()+21600000)
	l.eq(0, "SELECT COUNT(*) FROM node_authority_sync WHERE scope_id IN (?,?) AND state<>'blocked'", a.Scope.Owner.OwnerID, other.Scope.Owner.OwnerID)
	t.Logf("D03 concurrent stop while readback outstanding. SQL lock+commit %v, observed stops and late result rejection %v", lock, time.Since(since))
}
func TestPermissionDBDeadlines(t *testing.T) {
	l := fixture(t)
	a := l.newRule(7)
	b := l.extra(a, 7)
	exit := endpoint(a, 8, "exit")
	a.Required = []wire.Scope{exit.Scope}
	l.publish(a, exit)
	l.publish(b)
	at := l.at.Load()
	for i := 0; i < 3; i++ {
		l.tick(false)
	}
	end := at + 21600000
	l.deadline(a, end)
	l.deadline(exit, end)
	l.deadline(b, end)
	l.at.Add(1800000)
	l.offline.Store(8)
	l.tick(false)
	l.deadline(a, end)
	l.deadline(b, end+1800000)
	l.offline.Store(0)
	l.ok(l.run.ConnectedAgain(l.ctx, 8))
	l.tick(false)
	l.tick(false)
	l.deadline(a, end+1800000)
	l.exec("UPDATE user_tunnel SET exp_time=? WHERE id=?", at+8100000, a.GrantID)
	l.touch(a)
	l.tick(false)
	l.tick(false)
	l.deadline(a, at+8100000)
	t.Log("D05 confirmed exit 06:00, independent rule 06:30, recovery 06:30, grant truncates to 02:15")
}
func TestPermissionDBCalendar(t *testing.T) {
	l := fixture(t)
	for _, kind := range []string{billing.User, billing.Grant} {
		at := time.Date(2026, 4, 14, 23, 0, 0, 0, billing.Zone).UnixMilli()
		l.at.Store(at)
		a := l.newRule(9, 30, 30)
		id := a.UserID
		if kind == billing.Grant {
			id = a.GrantID
		}
		// A real drain starts with a confirmed active entry. Use another
		// idle entry of the same account as the renewable control.
		current := l.extra(a, 9)
		l.publish(a)
		l.publish(current)
		l.tick(false)
		l.deadline(a, at+6*3600000)
		drainEnd := at + 4*3600000
		l.tx(func(tx *sql.Tx) error {
			op := wire.ID()
			ts := []Target{a}
			if e := Hold(l.ctx, tx, ts, op, at); e != nil {
				return e
			}
			return MarkDraining(l.ctx, tx, ts, op, drainEnd)
		})
		l.tick(false)
		l.deadline(a, drainEnd)
		l.offline.Store(9)
		p, e := billing.BeginBoundary(l.ctx, l.db, kind, id, 15, at, nil)
		l.ok(e)
		ns, e := p.Outstanding(l.ctx, l.db)
		l.ok(e)
		if len(ns) != 1 || ns[0] != 9 {
			t.Fatal(ns)
		}
		l.tick(false)
		l.eq(time.Date(2026, 4, 30, 0, 0, 0, 0, billing.Zone).UnixMilli(), "SELECT next_reset_at FROM billing_balance_state WHERE subject_kind=? AND subject_id=?", kind, id)
		l.ok(billing.RecoverPlans(l.ctx, l.db, at))
		l.offline.Store(0)
		p, e = billing.BeginBoundary(l.ctx, l.db, kind, id, 15, at, nil)
		l.ok(e)
		l.tick(false)
		l.deadline(a, at+3600000)
		l.deadline(current, at+3600000)
		found := false
		for _, v := range l.actions {
			if v.Scope == a.Scope && v.Permit.DrainUntil == drainEnd && v.Permit.PlannedResetAt == at+3600000 {
				found = true
			}
		}
		if !found {
			t.Fatal("no confirmed drain-only shortening", l.actions)
		}
		l.tx(func(tx *sql.Tx) error {
			book, e := billing.Lock(l.ctx, tx, a.UserID)
			if e != nil {
				return e
			}
			book.Now = time.UnixMilli(at)
			s := book.Owner
			if kind == billing.Grant {
				s, e = book.Grant(id)
				if e != nil {
					return e
				}
			}
			d := int64(15)
			if e = p.Check(book, s, d); e != nil {
				return e
			}
			return book.Settle(s, &d)
		})
		l.at.Add(3600000)
		for n := 0; n < 2; n++ {
			l.ok(billing.Calendar(l.ctx, l.db, l.at.Load()))
		}
		l.eq(1, "SELECT COUNT(*) FROM billing_period WHERE subject_kind=? AND subject_id=? AND period_id=?", kind, id, l.at.Load())
		l.tick(false)
		l.deadline(a, at+3600000)
		l.deadline(current, at+7*3600000)
		l.intent(current, Deleted)
		l.tick(true)
		t.Logf("D05 %s, 03:00 offline rejected, confirmed short 00:00, indexed idle restart settled once", kind)
		l.intent(a, Deleted)
		l.tick(true)
	}
}
func TestPermissionDBEligibility(t *testing.T) {
	l := fixture(t)
	for _, days := range [][2]int64{{1, 15}, {15, 1}} {
		l.at.Store(time.Date(2026, 3, 31, 23, 59, 30, 0, billing.Zone).UnixMilli())
		a := l.newRule(10, days[0], days[1])
		b := l.extra(a, 10)
		temp := l.newRule(11, days[0], days[1])
		l.publish(a)
		l.publish(b)
		l.publish(temp)
		l.tick(false)
		l.intent(a, Paused)
		l.tx(func(tx *sql.Tx) error {
			book, e := billing.Lock(l.ctx, tx, a.UserID)
			if e != nil {
				return e
			}
			book.Now = time.UnixMilli(l.at.Load())
			g, e := book.Grant(a.GrantID)
			if e != nil {
				return e
			}
			if e = book.Apply(book.Owner, Row{"in_flow": int64(1 << 30)}, false); e != nil {
				return e
			}
			if e = book.Apply(g, Row{"in_flow": int64(1 << 30)}, false); e != nil {
				return e
			}
			return book.Block(book.Owner)
		})
		l.tick(true)
		l.exec("UPDATE forward SET status=0 WHERE id IN (?,?)", a.Scope.Owner.OwnerID, b.Scope.Owner.OwnerID)
		l.intent(a, Paused)
		l.at.Add(30000)
		l.restart()
		l.ok(billing.Calendar(l.ctx, l.db, l.at.Load()))
		l.tick(false)
		l.deadline(a, 0)
		l.deadline(b, 0)
		l.deadline(temp, l.at.Load()+21600000)
		l.eq(1, "SELECT COUNT(*) FROM rule_intent WHERE owner_kind='forward' AND owner_id=? AND intent='disabled' AND reason='quota'", b.Scope.Owner.OwnerID)
		l.eq(1, "SELECT COUNT(*) FROM rule_intent WHERE owner_kind='forward' AND owner_id=? AND intent='paused'", a.Scope.Owner.OwnerID)
		if days[0] == 1 {
			l.eq(1<<30, "SELECT in_flow FROM user_tunnel WHERE id=?", a.GrantID)
			l.exec("UPDATE forward SET status=1 WHERE id=?", b.Scope.Owner.OwnerID)
			l.tx(func(tx *sql.Tx) error {
				epoch, e := Intent(l.ctx, tx, b.Scope.Owner, Enabled, "manual", l.at.Load())
				if e != nil {
					return e
				}
				b.Scope.PolicyEpoch = epoch
				return Publish(l.ctx, tx, []Target{b}, "resume", l.at.Load())
			})
			l.tick(false)
			l.deadline(b, l.at.Load()+21600000)
			l.deadline(a, 0)
		} else {
			l.eq(1<<30, "SELECT in_flow FROM user WHERE id=?", a.UserID)
		}
		l.intent(temp, Paused)
		l.tick(true)
		l.touch(temp)
		l.tick(false)
		l.deadline(temp, 0)
	}
	t.Log("D05 both calendars, explicit resume after formal exhaustion, second manual pause remains, no restart of disabled services")
}
func TestPermissionDBDuplicate(t *testing.T) {
	l := fixture(t)
	a := l.newRule(12)
	l.publish(a)
	l.send = func(_ int64, x wire.Authority) bool { return false }
	l.tick(false)
	var saved string
	l.ok(l.db.QueryRow("SELECT pending FROM node_authority_sync WHERE scope_id=? AND scope_kind='forward'", a.Scope.Owner.OwnerID).Scan(&saved))
	if saved == "" {
		t.Fatal("no pending payload")
	}
	l.send = nil
	l.at.Add(1200)
	l.tick(false)
	l.deadline(a, l.at.Load()-1200+21600000)
	l.intent(a, Deleted)
	l.tx(func(tx *sql.Tx) error {
		_, e := Intent(l.ctx, tx, a.Scope.Owner, Enabled, "resume", l.at.Load())
		if !errors.Is(e, wire.ErrRestricted) {
			t.Fatal("deleted restored")
		}
		return nil
	})
}

func TestPermissionDBRefresh(t *testing.T) {
	l := fixture(t)
	x := l.newRule(1)
	other := endpoint(x, 1, "healthy")
	l.publish(x, other)
	send := l.run.Send
	l.run.Send = func(ctx context.Context, id string, b wire.SyncAuthority) (wire.AuthorityReceipt, error) {
		res, e := send(ctx, id, b)
		for i, item := range b.Items {
			if item.Scope == x.Scope {
				res.Items[i] = wire.Applied{Scope: item.Scope, Step: item.Step, Result: "UNCONFIRMED", Reason: "wallet_obsolete"}
			}
		}
		return res, e
	}
	l.tick(false)
	l.eq(1, "SELECT COUNT(*) FROM resource_step WHERE op_id=? AND state='superseded'", x.OpID)
	l.restart()
	l.at.Add(1200)
	l.tick(false)
	l.eq(2, "SELECT COUNT(*) FROM resource_step WHERE op_id=? AND state='applied'", x.OpID)
	if len(l.actions) != 3 || l.actions[2].Scope != x.Scope || l.actions[2].Permit.AuthorityRev <= l.actions[0].Permit.AuthorityRev {
		t.Fatal("wrong refresh after an intervening settlement")
	}
}

// A decommissioned exit never acknowledges its pending operation. Closing
// that exact generation must leave the successor and its sync task alone.
func TestPermissionDBRetirePending(t *testing.T) {
	l := fixture(t)
	entry := l.newRule(1)
	old := endpoint(entry, 2, "exit")
	next := old
	next.Scope.Object.Generation++
	next.OpID = wire.ID()
	l.publish(entry, old, next)
	now := l.at.Load()
	l.tx(func(tx *sql.Tx) error {
		for _, tr := range []Target{old, next} {
			cmd := wire.ResourceCommand{Scope: tr.Scope}
			cmd.Sign(wire.ID(), "retire", "retire")
			if _, e := control.BeginIntent(l.ctx, tx, control.Plan{ID: cmd.Step.OpID, Owner: cmd.Scope.Owner, Purpose: "remove", Digest: cmd.Step.Digest, Members: []control.Member{control.Allow(cmd.Scope, cmd.Step.OpID, "retire")}}, now); e != nil {
				return e
			}
			if e := control.BindCommand(l.ctx, tx, &cmd); e != nil {
				return e
			}
			if err := recordStep(l.ctx, tx, cmd.Scope, cmd.Step, cmd, now); err != nil {
				return err
			}
		}
		return Retire(l.ctx, tx, old.Scope, now)
	})
	checkState := "SELECT COUNT(*) FROM resource_step WHERE scope_key=? AND action='retire' AND state=? AND receipt IS NULL"
	l.eq(1, checkState, Key(old.Scope), "superseded")
	l.eq(1, checkState, Key(next.Scope), "planned")
	task := "SELECT COUNT(*) FROM node_authority_sync WHERE scope_kind='forward' AND scope_id=? AND node_id=? AND state=?"
	id := entry.Scope.Owner.OwnerID
	l.eq(1, task, id, 2, "due")
	l.tx(func(tx *sql.Tx) error { return Retire(l.ctx, tx, next.Scope, now+1) })
	l.touch(entry)
	l.eq(1, checkState, Key(next.Scope), "superseded")
	l.eq(1, task, id, 2, "blocked")
	l.eq(1, task, id, 1, "due")
}

// Repeated snapshots while a shared balance is being reconciled should
// schedule one replacement. Each running permit still has its own refresh.
func TestPermissionDBSharedRecoveryAndTwoRefreshes(t *testing.T) {
	l := fixture(t)
	const node = 61 // The deterministic stagger is zero on this node.
	a := l.newRule(node)
	b := l.extra(a, node)
	l.publish(a)
	l.publish(b)
	l.tick(false)
	applied := func() []wire.Authority {
		var items []wire.Authority
		for _, v := range l.actions {
			if v.Scope == a.Scope || v.Scope == b.Scope {
				items = append(items, v)
			}
		}
		return items
	}
	ev := wire.Evidence{Site: site(node), BootID: "verified", ModeEpoch: 1, Page: wire.Part{SyncRev: 1, Part: 1, Parts: 1, Full: true, Complete: true, BatchID: wire.ID()}}
	for _, v := range applied() {
		step := v.Step
		o := wire.Observation{Scope: v.Scope, Step: &step, BootID: ev.BootID, Mode: wire.Autonomous, ModeEpoch: 1, Reason: "reconcile", ActualDigest: v.Scope.ConfigDigest, Available: true, AppliedRev: v.Permit.AuthorityRev, AppliedUntil: l.at.Load() + 21600000}
		ev.Items = append(ev.Items, o)
	}
	if len(ev.Items) != 2 {
		t.Fatal("initial authority", len(ev.Items))
	}
	l.at.Add(10000)
	for i := 0; i < 4; i++ {
		ev.Page.BatchID = wire.ID()
		ev.Page.SyncRev++
		l.ok(l.run.Observe(l.ctx, "s61", ev))
		l.eq(1, "SELECT COUNT(*) FROM resource_authority WHERE scope_key IN (?,?) AND verified_at IS NULL", Key(a.Scope), Key(b.Scope))
	}
	l.tick(false)
	if len(applied()) != 3 {
		t.Fatal("duplicated reapproval", len(applied()))
	}
	for cycle := 1; cycle <= 2; cycle++ {
		l.at.Add(1800000)
		l.tick(false)
		l.tick(false)
		l.deadline(a, l.at.Load()+21600000)
		l.deadline(b, l.at.Load()+21600000)
		if n := len(applied()); n != 3+2*cycle {
			t.Fatal(cycle, n)
		}
		t.Logf("cycle %d, both deadlines %d, total confirmed %d", cycle, l.at.Load()+21600000, len(applied()))
	}
	// A stopped restoration has no active permit to borrow from a sibling.
	ev.Page.SyncRev++
	ev.Page.BatchID = wire.ID()
	ev.Items = nil
	actions := applied()
	for _, v := range actions[len(actions)-2:] {
		step := v.Step
		ev.Items = append(ev.Items, wire.Observation{Scope: v.Scope, Step: &step, BootID: ev.BootID, Mode: wire.Autonomous, ModeEpoch: 1, Reason: "recovered", AppliedRev: v.Permit.AuthorityRev, AppliedUntil: l.at.Load() + 21600000})
	}
	l.at.Add(50)
	l.ok(l.run.Observe(l.ctx, "s61", ev))
	l.eq(2, "SELECT COUNT(*) FROM resource_authority WHERE scope_key IN (?,?) AND verified_at IS NULL", Key(a.Scope), Key(b.Scope))
	l.tick(false)
	if len(applied()) != 9 {
		t.Fatal("each stopped resource must be reapproved")
	}
}

// Large sites share a single wallet. The node must be able to return a
// receipt between groups without changing the snapshot or the step IDs.
func TestPermissionDBBatchedWallet(t *testing.T) {
	l := fixture(t)
	const node = 86
	rules := []Target{l.newRule(node)}
	for len(rules) < 20 {
		rules = append(rules, l.extra(rules[0], node))
	}
	for _, rule := range rules {
		l.publish(rule)
	}
	var sizes []int
	var snapshot string
	send := l.run.Send
	l.run.Send = func(ctx context.Context, sid string, b wire.SyncAuthority) (wire.AuthorityReceipt, error) {
		if b.Site.NodeID == node {
			sizes = append(sizes, len(b.Items))
			if snapshot == "" {
				snapshot = b.Wallet.SnapshotID
			}
			if snapshot == "" || snapshot != b.Wallet.SnapshotID {
				t.Error("wallet changed between commands")
			}
		}
		return send(ctx, sid, b)
	}
	l.tick(false)
	if len(sizes) < 2 || len(sizes) >= len(rules) {
		t.Fatalf("expected bounded batches for one wallet, got %v", sizes)
	}
	for _, rule := range rules {
		l.deadline(rule, l.at.Load()+21600000)
	}
	if len(l.seen) != len(rules) || len(l.actions) != len(rules) {
		t.Fatalf("duplicate or missing resource: %v", sizes)
	}
	t.Logf("one shared wallet, grants per command: %v", sizes)
}

// The relay sent using the exit's old receipt. An exit ACK that arrives
// before the relay confirms cannot replace the relay's in-flight command.
func TestPermissionDBDownstreamDuringGrant(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprint("partial-", partial), func(t *testing.T) {
			l := fixture(t)
			in := l.newRule(1)
			exit := endpoint(in, 2, "exit")
			in.Required = []wire.Scope{exit.Scope}
			sibling := endpoint(in, 1, "probe")
			l.publish(in, sibling, exit)
			for i := 0; i < 3; i++ {
				l.tick(false)
			}
			end := l.at.Load() + 21600000
			l.deadline(in, end)
			l.deadline(exit, end)
			l.at.Add(1800000)
			l.touch(in)
			due, err := l.run.due(l.ctx, false, l.at.Load())
			l.ok(err)
			due = slices.DeleteFunc(due, func(k Work) bool { return k.Owner != in.Scope.Owner })
			if len(due) != 2 {
				t.Fatalf("refresh work: %v", due)
			}
			if due[0].Node != 1 {
				due[0], due[1] = due[1], due[0]
			}
			// Persist the upstream decision, allow downstream to advance,
			// then deliver the original receipt, possibly in two parts.
			b, err := l.run.prepare(l.ctx, due[0], site(1), "", l.at.Load(), map[walletKey]*wire.Wallet{})
			l.ok(err)
			if len(b.Items) != 2 {
				t.Fatal("missing prepared permissions")
			}
			l.run.dispatch(l.ctx, due[1:])
			l.deadline(exit, end+1800000)
			want := end + 1800000
			if partial {
				// The downstream renews twice while the unconfirmed parent
				// still has exactly its first immutable batch.
				l.at.Add(1500)
				l.exec("UPDATE node_authority_sync SET next_refresh_at=1 WHERE scope_kind='forward' AND scope_id=? AND node_id=2", in.Scope.Owner.OwnerID)
				l.ok(l.run.Wake(l.ctx, l.at.Load()))
				work, err := l.run.due(l.ctx, false, l.at.Load())
				l.ok(err)
				current := slices.DeleteFunc(work, func(k Work) bool { return k.Owner != exit.Scope.Owner || k.Node != 2 })
				if len(current) != 1 {
					t.Fatal("second downstream update", current)
				}
				l.run.dispatch(l.ctx, current)
				want += 1500
				l.deadline(exit, want)
			}
			l.send = func(_ int64, a wire.Authority) bool { return !partial || a.Scope != sibling.Scope }
			l.run.transmit(l.ctx, site(1), "s1", []batch{b})
			l.deadline(in, end)
			l.send = nil
			if partial {
				l.exec("DELETE FROM resource_step WHERE scope_key=? AND state='applied'", Key(in.Scope))
				l.at.Add(1200)
				l.restart()
				l.tick(false)
			}
			n := len(l.actions)
			l.tick(false)
			l.tick(false)
			l.deadline(in, want)
			count := 0
			for _, sent := range l.actions[n:] {
				// Advancing the clock can make earlier fixtures due too.
				if sent.Scope.Owner != in.Scope.Owner {
					continue
				}
				if sent.Scope != in.Scope {
					t.Fatal("unrelated endpoint refreshed", sent.Scope)
				}
				count++
			}
			if count != 1 {
				t.Fatal("expected one catch-up for the dependent resource", count)
			}
			l.deadline(sibling, end+1800000)
		})
	}
}

func TestPermissionDBEarlierLocalDeadline(t *testing.T) {
	l := fixture(t)
	in := l.newRule(91)
	exit := endpoint(in, 92, "exit")
	in.Required = []wire.Scope{exit.Scope}
	l.publish(in, exit)
	send := l.run.Send
	grants := 0
	l.run.Send = func(ctx context.Context, id string, b wire.SyncAuthority) (wire.AuthorityReceipt, error) {
		res, err := send(ctx, id, b)
		for i, v := range b.Items {
			if v.Scope == in.Scope {
				grants++
				res.Items[i].AppliedUntil -= 15000
			}
		}
		return res, err
	}
	for i := 0; i < 6; i++ {
		l.tick(false)
	}
	l.deadline(in, l.at.Load()+21600000-15000)
	l.deadline(exit, l.at.Load()+21600000)
	if grants != 1 {
		t.Fatal("an earlier local cutoff caused repeated grants", grants)
	}
}

func TestPermissionDBRenewalAfterNodeRestart(t *testing.T) {
	l := fixture(t)
	// A single server reschedules a full page at the same instant. The
	// next server's normal renewal must still be selectable on this tick.
	rows := ""
	for id := 1; id <= 1024; id++ {
		rows += fmt.Sprintf("(8201,'forward',%d,1,'due',1),", id)
	}
	l.exec("INSERT INTO node_authority_sync(node_id,scope_kind,scope_id,due_at,state,updated_at) VALUES " + rows + "(8202,'forward',1,2,'due',1)")
	defer l.exec("DELETE FROM node_authority_sync WHERE node_id IN(8201,8202)")
	list, e := l.run.due(l.ctx, false, 2)
	l.ok(e)
	if !slices.ContainsFunc(list, func(k Work) bool { return k.Node == 8202 }) {
		t.Fatal("another server is hidden by the backlog")
	}
}
