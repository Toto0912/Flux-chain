package authority

import (
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type fakeEngine struct{ starts, stops, reads int }

func (d *fakeEngine) ReadBack(wire.Authority) bool { d.reads++; return true }
func (d *fakeEngine) Install(a wire.Authority, w wire.Wallet, t int64, check func() bool) (string, error) {
	if !check() {
		return "", wire.ErrRestricted
	}
	d.starts++
	return "read-back", nil
}
func (d *fakeEngine) Stop(wire.Restriction) (string, error) { d.stops++; return "closed", nil }
func setup(t *testing.T) (*Manager, Startup, wire.Authority, wire.Wallet, *fakeEngine) {
	t.Helper()
	a, w := testkit.Sample()
	opt := Startup{Site: a.Scope.Object.Site, Boot: "first", Now: testkit.At, Initialize: true, ClockTrusted: true, Ledger: "checkpoint"}
	disk, data, allow, e := Open(t.TempDir(), opt)
	t.Cleanup(func() { _ = disk.Close() })
	if allow || e != nil {
		t.Fatal(allow, e)
	}
	d := &fakeEngine{}
	m := New(disk, data, d)
	m.Clock = func() int64 { return testkit.At + 2 }
	if e = m.Session("one", opt.Site); e != nil {
		t.Fatal(e)
	}
	return m, opt, a, w, d
}
func ready(t *testing.T, m *Manager, a wire.Authority) {
	t.Helper()
	g := wire.AdmissionScope{ModeEpoch: 1, State: "READY", Revision: 2, Ready: []string{a.Scope.Owner.Key()}}
	v := wire.SyncAuthority{Site: a.Scope.Object.Site, Page: wire.Part{SyncRev: 1, BatchID: "gate", Part: 1, Parts: 1, Complete: true, Full: true}, Gate: &g}
	if r, e := m.Sync("one", v); e != nil || !r.Complete {
		t.Fatal(r, e)
	}
}
func TestSafeApprovalAndRetry(t *testing.T) {
	m, opt, a, w, d := setup(t)
	if _, e := m.apply("one", a, w, true); e == nil {
		t.Fatal("before readiness")
	}
	ready(t, m, a)
	r, e := m.apply("one", a, w, true)
	if e != nil || r.AppliedRev != 5 {
		t.Fatal(e, r)
	}
	if z, e := m.apply("one", a, w, true); e != nil || z.Proof != r.Proof || d.starts != 1 {
		t.Fatal(z, e)
	}
	b := a
	b.Permit.ValidUntil--
	testkit.Sign(&b, "op-1")
	if _, e = m.apply("one", b, w, true); e == nil {
		t.Fatal("same version different contents")
	}
	x := testkit.Deny(a)
	deny := wire.RestrictAuthority{Site: opt.Site, Items: []wire.Restriction{x}}
	v, e := m.Restrict("one", deny)
	if e != nil || v.Items[0].Result != "BLOCKED" {
		t.Fatal(e, v)
	}
	if _, e = m.apply("one", a, w, true); e == nil {
		t.Fatal("delayed allow")
	}
	if _, e = m.Restrict("one", deny); e != nil || d.stops != 1 {
		t.Fatal("repeated restriction", e)
	}
	if _, ok := m.Live(a.Scope, false); ok {
		t.Fatal("revived")
	}
	b = a
	b.Permit.AuthorityRev = 7
	b.Scope.PolicyEpoch = x.Scope.PolicyEpoch + 1
	b.Permit.DeniedThrough = 6
	testkit.Sign(&b, "op-7")
	if _, e = m.apply("one", b, w, true); e == nil {
		t.Fatal("unapproved after deny")
	}
	b.Permit.ReapproveAfter = 6
	testkit.Sign(&b, "op-7")
	if _, e = m.apply("one", b, w, true); e != nil {
		t.Fatal(e)
	}
	m.Session("two", opt.Site)
	if _, e = m.apply("one", b, w, true); e == nil {
		t.Fatal("late session")
	}
}
func TestJumpAndCrash(t *testing.T) {
	for _, revoked := range []bool{false, true} {
		m, opt, a, w, d := setup(t)
		ready(t, m, a)
		if _, e := m.apply("one", a, w, true); e != nil {
			t.Fatal(e)
		}
		b := a
		b.Permit.AuthorityRev = 7
		if revoked {
			b.Permit.DeniedThrough = 6
		}
		testkit.Sign(&b, "op-7")
		if _, e := m.apply("one", b, w, false); e == nil {
			t.Fatal("missing delta")
		}
		if _, e := m.apply("one", b, w, true); (e == nil) == revoked {
			t.Fatal(e, revoked)
		}
		if !revoked {
			continue
		}
		m.disk.beforeCommit = func() error { return errors.New("disk full") }
		x := testkit.Deny(a)
		for i := 0; i < 2; i++ {
			if _, e := m.restrict("one", opt.Site, x); e == nil {
				t.Fatal("false ack")
			}
		}
		if _, ok := m.Live(a.Scope, true); ok || d.stops != 1 {
			t.Fatal("not blocked")
		}
		if m.disk.Seal(m.data, "checkpoint", testkit.At+20) == nil {
			t.Fatal("seal after write error")
		}
		opt.Now += 30
		opt.Initialize = false
		if err := m.disk.Close(); err != nil {
			t.Fatal(err)
		}
		after, saved, offline, err := Open(m.disk.dir, opt)
		defer after.Close()
		if err != nil || offline || saved.Records[a.Scope.Key()].Authority.Permit.AuthorityRev != 5 {
			t.Fatal(err, offline)
		}
	}
}
func TestSealConsumed(t *testing.T) {
	for _, fault := range []string{"normal", "restore", "known-copy", "copy-with-wrong-ledger", "ledger", "clock", "ntp", "missing", "damage"} {
		t.Run(fault, func(t *testing.T) {
			m, opt, a, w, _ := setup(t)
			ready(t, m, a)
			if _, e := m.apply("one", a, w, true); e != nil {
				t.Fatal(e)
			}
			if e := m.disk.Seal(m.data, opt.Ledger, opt.Now+8); e != nil {
				t.Fatal(e)
			}
			opt.Now += 10
			opt.Initialize = false
			opt.Boot = "second"
			switch fault {
			case "known-copy", "copy-with-wrong-ledger":
				if fault == "copy-with-wrong-ledger" {
					opt.Ledger = "unmatched"
				}
				if err := os.WriteFile(filepath.Join(m.disk.dir, RestoreFile), []byte("restore=maintenance"), 0600); err != nil {
					t.Fatal(err)
				}
			case "restore":
				opt.Restored = true
			case "ledger":
				opt.Ledger = "unmatched"
			case "ntp":
				opt.ClockTrusted = false
			case "clock":
				opt.Now -= 60000
			case "missing":
				os.Remove(filepath.Join(m.disk.dir, RunFile))
			case "damage":
				os.WriteFile(filepath.Join(m.disk.dir, StateFile), []byte("{}"), 0600)
			}
			disk, _, allow, e := Open(m.disk.dir, opt)
			if fault == "known-copy" || fault == "copy-with-wrong-ledger" {
				if _, statErr := os.Stat(filepath.Join(m.disk.dir, RestoreFile)); e != nil || !os.IsNotExist(statErr) {
					t.Fatal(e, statErr)
				}
			}
			// A validated backup proves where counting stopped, even though
			// no restored permit may start a listener before reconciliation.
			complete := fault == "normal" || fault == "ntp" || fault == "clock" || fault == "restore" || fault == "known-copy"
			if (disk != nil && disk.VerifiedShutdown()) != complete {
				t.Fatal("wrong accounting evidence", fault, e)
			}
			if allow != (fault == "normal") || allow && e != nil {
				t.Fatal(allow, e)
			}
			if err := disk.Close(); err != nil {
				t.Fatal(err)
			}
			next, _, ok, _ := Open(m.disk.dir, opt)
			defer next.Close()
			if ok || next != nil && next.VerifiedShutdown() {
				t.Fatal("replayed seal")
			}
		})
	}
}

func TestMeasurementAndPermissionTime(t *testing.T) {
	m, _, _, _, _ := setup(t)
	if at, _ := m.MeterTime(); at != 0 {
		t.Fatal("uncalibrated", at)
	}
	now := time.Now()
	m.Calibrate(now.UnixMilli()-1020, now.Add(-40*time.Millisecond), now)
	at, u := m.MeterTime()
	if at < now.UnixMilli()-1000 || at > time.Now().UnixMilli()-999 || u != 21 {
		t.Fatal(at, u)
	}
	saved := New(m.disk, m.data, m.Adapter)
	// After restart a wall clock advance must not extend any permit.
	if saved.Clock() < now.UnixMilli() {
		t.Fatal("extended deadline")
	}
	if _, u = saved.MeterTime(); u < 510 {
		t.Fatal("lost measurement error", u)
	}
	// A refined clock estimate may not move a stream back in time.
	m.lastSample.Store(at + 400)
	m.Calibrate(now.UnixMilli()-1010, now.Add(-20*time.Millisecond), now)
	next, du := m.MeterTime()
	if next < at+400 || next-du > time.Now().UnixMilli()-1010 {
		t.Fatal(next, du)
	}
}

func TestCleanRestartWithClockOffset(t *testing.T) {
	// A normal local restart can take less time than the measured offset.
	const wall int64 = testkit.At
	s := Snapshot{LastTime: wall + 1005, Measured: &MeterBounds{LowOffset: 990, HighOffset: 1010}}
	r := runRecord{At: wall + 1009, LocalAt: wall}
	opt := Startup{ClockTrusted: true, Now: wall + 180}
	if !r.timeConfirmed(s, opt) || s.Measured.upper(opt.Now) != wall+1190 {
		t.Fatal("healthy clock, rapid restart")
	}
	opt.Now = wall - 300
	if r.timeConfirmed(s, opt) {
		t.Fatal("actual wall rollback")
	}
	opt.Now = wall + 200
	opt.ClockTrusted = false
	if r.timeConfirmed(s, opt) {
		t.Fatal("untrusted startup clock")
	}
	opt.ClockTrusted = true
	s.LastTime = wall + 1800
	if r.timeConfirmed(s, opt) {
		t.Fatal("unexplained drift")
	}
}

type losingEngine struct {
	*fakeEngine
	manager *Manager
	kept    wire.Step
	end     int64
}

func (e *losingEngine) Install(a wire.Authority, w wire.Wallet, end int64, ok func() bool) (string, error) {
	s, err := e.fakeEngine.Install(a, w, end, ok)
	e.manager.Disconnect("one")
	return s, err
}
func (e *losingEngine) Retain(a wire.Authority, _ wire.Step, until int64) bool {
	e.kept = a.Step
	e.end = until
	return true
}
func TestDisconnectDuringRenewal(t *testing.T) {
	m, _, a, w, d := setup(t)
	ready(t, m, a)
	a.Permit.ValidUntil = testkit.At + 90000
	testkit.Sign(&a, "op-existing")
	orig, err := m.apply("one", a, w, true)
	if err != nil {
		t.Fatal(err)
	}
	engine := &losingEngine{fakeEngine: d, manager: m}
	m.Adapter = engine
	b := a
	b.Permit.ValidUntil += 30000
	b.Permit.AuthorityRev++
	testkit.Sign(&b, "op-refresh")
	if _, e := m.apply("one", b, w, true); e == nil {
		t.Fatal("confirmed after session loss")
	}
	r, ok := m.Live(a.Scope, false)
	if !ok || r.Authority.Step != a.Step || r.Until != orig.AppliedUntil || d.stops != 0 || engine.kept != a.Step || engine.end != orig.AppliedUntil {
		t.Fatalf("predecessor lost or extended: live=%t stops=%d until=%d", ok, d.stops, engine.end)
	}
	if e := m.Session("two", a.Scope.Object.Site); e != nil {
		t.Fatal(e)
	}
	receipt := m.staleWallet("two", b)
	if receipt.Result != "UNCONFIRMED" || receipt.Reason != "wallet_obsolete" || receipt.Step != b.Step {
		t.Fatalf("interrupted renewal not replaceable: %+v", receipt)
	}
}

type cancelledRefresh struct {
	*losingEngine
	live bool
}

func (e *cancelledRefresh) Install(a wire.Authority, w wire.Wallet, deadline int64, check func() bool) (string, error) {
	e.manager.Disconnect("one")
	return e.fakeEngine.Install(a, w, deadline, check)
}

func (e *cancelledRefresh) Retain(a wire.Authority, attempted wire.Step, deadline int64) bool {
	return e.live && e.losingEngine.Retain(a, attempted, deadline)
}

func TestRenewalSessionLostBeforeWrite(t *testing.T) {
	for _, live := range []bool{true, false} {
		name := "unverified"
		if live {
			name = "verified"
		}
		t.Run(name, func(t *testing.T) {
			m, _, a, w, d := setup(t)
			ready(t, m, a)
			a.Permit.ValidUntil = testkit.At + 90000
			testkit.Sign(&a, "op-existing")
			initial, err := m.apply("one", a, w, true)
			if err != nil {
				t.Fatal(err)
			}
			engine := &cancelledRefresh{losingEngine: &losingEngine{fakeEngine: d, manager: m}, live: live}
			m.Adapter = engine
			next := a
			next.Permit.ValidUntil += 30000
			next.Permit.AuthorityRev++
			testkit.Sign(&next, "op-refresh")
			if _, err = m.apply("one", next, w, true); err == nil {
				t.Fatal("acknowledged after session ended")
			}
			r, found := m.Live(a.Scope, false)
			if !found || r.Authority.Step != a.Step || r.Until != initial.AppliedUntil || d.starts != 1 || d.stops != 0 {
				t.Fatal("lost or changed predecessor")
			}
			v, ok, e := m.data.Steps.Find(next.Scope, next.Step)
			if e != nil || !ok {
				t.Fatal("no durable step", e)
			}
			seal := m.disk.Seal(m.data, "checkpoint", m.Clock())
			if !live {
				if v.Result != "PENDING" || seal == nil {
					t.Fatal("sealed an ambiguous kernel change")
				}
				return
			}
			if v.Result != "UNCONFIRMED" || v.Reason != "wallet_obsolete" || seal != nil || engine.kept != a.Step || engine.end != initial.AppliedUntil {
				t.Fatalf("verified predecessor left unsealable: result=%s reason=%s seal=%v old limit=%d retained=%d", v.Result, v.Reason, seal, initial.AppliedUntil, engine.end)
			}
		})
	}
}

type recoveredAdapter struct {
	*fakeEngine
	stopped bool
}

func (e *recoveredAdapter) RestartFenced(wire.Authority) bool { return e.stopped }

func TestRecoveredRenewalNeedsOnlineApproval(t *testing.T) {
	for _, state := range []string{"PENDING", "APPLIED"} {
		t.Run(state, func(t *testing.T) {
			m, _, a, w, d := setup(t)
			ready(t, m, a)
			a.Permit.ValidUntil = testkit.At + 90000
			testkit.Sign(&a, "op-existing")
			if _, err := m.apply("one", a, w, true); err != nil {
				t.Fatal(err)
			}
			b := a
			b.Permit.ValidUntil += 30000
			b.Permit.AuthorityRev++
			testkit.Sign(&b, "op-renew")
			if state == "PENDING" {
				if e := m.begin(wire.Applied{Scope: b.Scope, Step: b.Step, Result: state}, Attempt{Grant: &b, Until: b.Permit.ValidUntil}); e != nil {
					t.Fatal(e)
				}
			} else if _, e := m.apply("one", b, w, true); e != nil {
				t.Fatal(e)
			}
			before, _, _ := m.data.Steps.Find(b.Scope, b.Step)
			runs := d.starts
			key := a.Scope.Key()
			old := m.data.Records[key]
			old.Stopped = true
			old.StopReason = "recovered"
			m.data.Records[key] = old
			m.resource(key)
			if e := m.persist(); e != nil {
				t.Fatal(e)
			}
			adapter := &recoveredAdapter{fakeEngine: d}
			m.Adapter = adapter
			assertBlocked := func(bad wire.Authority) {
				t.Helper()
				if r := m.staleWallet("one", bad); r.Result != "UNCONFIRMED" || r.Reason == "wallet_obsolete" {
					t.Fatal("overrode an uncertain result", r)
				}
			}
			assertBlocked(b)
			adapter.stopped = true
			forged := b
			forged.Permit.ValidUntil++
			assertBlocked(forged)
			old.StopReason = "revoked"
			m.data.Records[key] = old
			assertBlocked(b)
			old.StopReason = "recovered"
			m.data.Records[key] = old
			if r := m.staleWallet("old-session", b); r.Reason == "wallet_obsolete" {
				t.Fatal("obsolete control session")
			}
			for i := 0; i < 2; i++ {
				r := m.staleWallet("one", b)
				if r.Result != "UNCONFIRMED" || r.Reason != "wallet_obsolete" || r.Step != b.Step || r.AppliedUntil != 0 || r.Proof != "" {
					t.Fatal("did not resolve the fenced step", state, r.Reason)
				}
			}
			saved, ok, e := m.data.Steps.Find(b.Scope, b.Step)
			if !ok || e != nil || state == "APPLIED" && (saved.Result != "APPLIED" || saved.Proof != before.Proof) || state == "PENDING" && (saved.Result != "UNCONFIRMED" || saved.Reason != "wallet_obsolete") {
				t.Fatal("lost the original receipt or left the old renewal reusable")
			}
			if _, ok := m.Live(a.Scope, true); ok {
				t.Fatal("read-back reopened the old authority")
			}
			got, err := m.apply("one", b, w, true)
			if d.starts != runs || err == nil && (got.Result != "UNCONFIRMED" || got.Reason != "wallet_obsolete") {
				t.Fatal("replayed renewal")
			}
			fresh := b
			fresh.Permit.AuthorityRev++
			testkit.Sign(&fresh, "op-fresh")
			if r, e := m.apply("one", fresh, w, true); e != nil || r.Result != "APPLIED" || d.starts != runs+1 {
				t.Fatal("fresh approval did not recover", r.Result, e)
			}
		})
	}
}

func TestRestrictionSupersedesOnlyEarlierGrants(t *testing.T) {
	for _, name := range []string{"confirmed", "other-generation", "unfinished-stop", "missing-proof"} {
		t.Run(name, func(t *testing.T) {
			m, opt, a, w, d := setup(t)
			ready(t, m, a)
			if _, err := m.apply("one", a, w, true); err != nil {
				t.Fatal(err)
			}
			next := a
			next.Permit.AuthorityRev++
			if name == "other-generation" {
				next.Scope.Object.Generation++
			}
			testkit.Sign(&next, "before-crash")
			step := next.Step
			if name == "unfinished-stop" {
				old := testkit.Deny(a)
				old.Scope = next.Scope
				step = wire.NewStep("old-stop", "manual", "stop", "restrict", next.Scope, old.DenyRev, old.Payload())
			}
			touch(&m.changed.result, step.CommandID)
			touch(&m.changed.intent, step.OpID)
			if err := m.data.Steps.Remember(wire.Applied{Scope: next.Scope, Step: step, Result: "PENDING"}); err != nil {
				t.Fatal(err)
			}
			if err := m.persist(); err != nil {
				t.Fatal(err)
			}
			stop := testkit.Deny(a)
			stop.DenyRev = next.Permit.AuthorityRev + 1
			stop.Step = wire.NewStep("confirmed-stop", "pause", "stop", "restrict", stop.Scope, stop.DenyRev, stop.Payload())
			testkit.Denial(&stop)
			if name == "missing-proof" {
				m.Adapter = nil
			}
			result, err := m.restrict("one", opt.Site, stop)
			if name == "missing-proof" {
				if err == nil || result.Result == "BLOCKED" {
					t.Fatal("acknowledged an unverified stop")
				}
			} else if err != nil || result.Result != "BLOCKED" || result.Proof == "" {
				t.Fatal("stop", err, result)
			}
			initial, ok, err := m.data.Steps.Find(a.Scope, a.Step)
			if !ok || err != nil || initial.Result != "APPLIED" {
				t.Fatal("changed a historical receipt")
			}
			saved, ok, err := m.data.Steps.Find(next.Scope, step)
			if !ok || err != nil {
				t.Fatal("lost intent", err)
			}
			if name != "confirmed" {
				if saved.Result != "PENDING" || m.disk.Seal(m.data, opt.Ledger, m.Clock()) == nil {
					t.Fatal("unresolved step was discarded")
				}
				return
			}
			if saved.Result != "UNCONFIRMED" || saved.Reason != "wallet_obsolete" || saved.AppliedRev != 0 || saved.Proof != "" {
				t.Fatal("obsolete grant blocks unrelated clean shutdown", saved.Result)
			}
			if _, err = m.apply("one", next, w, true); err == nil || d.starts != 1 {
				t.Fatal("reactivated a stale grant")
			}
			if err = m.disk.Seal(m.data, opt.Ledger, m.Clock()); err != nil {
				t.Fatal(err)
			}
			opt.Initialize = false
			opt.Now += 50
			disk, reloaded, clean, err := Open(m.disk.dir, opt)
			defer disk.Close()
			if err != nil || !clean || !reloaded.Records[a.Scope.Key()].Stopped || reloaded.Floors[a.Scope.Owner.Key()].DeniedThrough != stop.DenyRev {
				t.Fatal("missing restriction or seal", err, clean)
			}
			r, ok, err := reloaded.Steps.Find(next.Scope, step)
			if !ok || err != nil || r.Result != "UNCONFIRMED" {
				t.Fatal("lost interrupted grant")
			}
		})
	}
}

func TestReadProgressBeforeTimeSync(t *testing.T) {
	m, opt, _, _, _ := setup(t)
	m.data.History.Highest = 3
	if e := m.persist(); e != nil {
		t.Fatal(e)
	}
	dir := m.disk.dir
	if e := m.disk.Seal(m.data, opt.Ledger, m.Clock()); e != nil {
		t.Fatal(e)
	}
	if e := m.disk.Close(); e != nil {
		t.Fatal(e)
	}
	for j := 0; j < 2; j++ {
		report, e := StartupProgress(dir, opt.Site)
		if e != nil || report.Highest != 3 {
			t.Fatal(e, report)
		}
	}
	wrong := opt.Site
	wrong.NodeID++
	if _, e := StartupProgress(dir, wrong); e == nil {
		t.Fatal("wrong instance")
	}
	opt.Now += 10
	opt.Initialize = false
	d, _, clean, e := Open(dir, opt)
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	if !clean {
		t.Fatal("handshake consumed seal")
	}
}
