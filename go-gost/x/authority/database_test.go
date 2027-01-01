package authority

import (
	"bytes"
	"errors"
	"github.com/go-gost/x/meter"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
	bolt "go.etcd.io/bbolt"
)

func equalOnDisk(t *testing.T, m *Manager) {
	t.Helper()
	s, n, e := m.disk.load()
	if e != nil || n != m.disk.run.Run || wire.Fingerprint("sealed", s) != wire.Fingerprint("sealed", m.data) {
		t.Fatal("in-memory and verified state diverged", s.Version, m.data.Version, n, e)
	}
}

// Corrupt only the disposable copy, leaving bbolt's own page and commit
// structure intact. The record set, not just the file header, is protected.
func TestStoreSetIntegrity(t *testing.T) {
	for _, fault := range []string{"missing", "extra", "old value", "other instance", "corrupt run", "missing marker", "missing db", "stale seal", "old db"} {
		t.Run(fault, func(t *testing.T) {
			m, opt, a, w, _ := setup(t)
			ready(t, m, a)
			d := m.disk
			if _, e := m.apply("one", a, w, true); e != nil {
				t.Fatal(e)
			}
			equalOnDisk(t, m)
			rk := slot(string(permitKey) + a.Scope.Key())
			var prev []byte
			if e := d.db.View(func(tx *bolt.Tx) error {
				prev = bytes.Clone(tx.Bucket(controlBucket).Get(rk))
				return nil
			}); e != nil || len(prev) == 0 {
				t.Fatal(e)
			}
			dbPath := d.path(StateFile)
			if fault == "old db" {
				if e := d.db.View(func(tx *bolt.Tx) error {
					out, e := os.OpenFile(d.path("copy.db"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
					if e != nil {
						return e
					}
					defer out.Close()
					if _, e = tx.WriteTo(out); e != nil {
						return e
					}
					return out.Sync()
				}); e != nil {
					t.Fatal(e)
				}
			}
			a.Permit.AuthorityRev++
			testkit.Sign(&a, "op-1")
			if _, e := m.apply("one", a, w, true); e != nil {
				t.Fatal(e)
			}
			equalOnDisk(t, m)
			if e := d.Seal(m.data, opt.Ledger, m.Clock()); e != nil {
				t.Fatal(e)
			}
			must := func(e error) {
				t.Helper()
				if e != nil {
					t.Fatal(e)
				}
			}
			must(os.WriteFile(d.path(legacyFile), []byte("{}"), 0600))
			opt.Now += 100
			switch fault {
			case "other instance":
				opt.Site.InstanceID = "other"
			case "corrupt run":
				must(os.WriteFile(d.path(RunFile), []byte("{}"), 0600))
			case "missing marker":
				must(os.Remove(d.path(ManifestFile)))
			case "missing db":
				must(os.Remove(dbPath))
			case "old db":
				must(os.Rename(d.path("copy.db"), dbPath))
			case "stale seal":
				proof, e := os.ReadFile(d.path(RunFile))
				must(e)
				fresh, _, ok, e := Open(d.dir, opt)
				if !ok || e != nil {
					t.Fatal(ok, e)
				}
				must(fresh.Close())
				must(os.WriteFile(d.path(RunFile), proof, 0600))
			default:
				db, err := bolt.Open(dbPath, 0600, &bolt.Options{Timeout: time.Second})
				must(err)
				must(db.Update(func(tx *bolt.Tx) error {
					b := tx.Bucket(controlBucket)
					switch fault {
					case "missing":
						return b.Delete(rk)
					case "extra":
						return b.Put(slot("runknown"), prev)
					default:
						return b.Put(rk, prev)
					}
				}))
				must(db.Close())
			}
			next, _, offline, err := Open(d.dir, opt)
			defer next.Close()
			if offline || next != nil && next.VerifiedShutdown() || fault != "stale seal" && err == nil {
				t.Fatal("incorrect admission", offline, err)
			}
			if fault == "missing db" {
				if _, e := os.Stat(dbPath); !os.IsNotExist(e) {
					t.Fatal("database recreated")
				}
			}
		})
	}
}

type failedClose struct{ *fakeEngine }

func (f failedClose) Stop(wire.Restriction) (string, error) {
	f.stops++
	if f.stops == 1 {
		return "", errors.New("stop pending")
	}
	return "stopped", nil
}

func TestFailedTransactionAndPhysicalRetry(t *testing.T) {
	for _, part := range []string{"intent", "receipt", "denial", "sweep"} {
		t.Run(part, func(t *testing.T) {
			m, opt, a, w, ad := setup(t)
			m.Adapter = failedClose{ad}
			ready(t, m, a)
			failAt := 1
			if part == "receipt" {
				failAt = 2
			}
			if part == "denial" || part == "sweep" {
				if _, e := m.apply("one", a, w, true); e != nil {
					t.Fatal(e)
				}
			}
			if part == "sweep" {
				m.Adapter = &cancelEngine{ad}
				k := a.Scope
				k.Object.ResourceID = "retired"
				c := wire.ResourceCommand{Scope: k}
				c.Sign("unused", "cancel", "cancel")
				testkit.Bind(&c)
				if _, e := m.execute("one", c); e != nil {
					t.Fatal(e)
				}
				confirm(t, m, proposed(t, opt.Site, wire.Manifest{}, wire.Retain(a.Scope, a.Step, "renew", 0)))
			}
			before := m.data.Version
			m.disk.beforeCommit = func() error {
				failAt--
				if failAt == 0 {
					return errors.New("simulated write failure")
				}
				return nil
			}
			var err error
			switch part {
			case "denial":
				_, err = m.restrict("one", opt.Site, testkit.Deny(a))
			case "sweep":
				_, err = m.sweep()
			default:
				_, err = m.apply("one", a, w, true)
			}
			if err == nil || !m.disk.failed || m.disk.Seal(m.data, opt.Ledger, m.Clock()) == nil {
				t.Fatal("unverified success")
			}
			s, _, err := m.disk.load()
			if err != nil {
				t.Fatal(err)
			}
			if part == "denial" {
				if !m.data.Records[a.Scope.Key()].Stopped || m.data.Floors[a.Scope.Owner.Key()].DeniedThrough != 6 || s.Version != before {
					t.Fatal("denial rolled back")
				}
			} else {
				equalOnDisk(t, m)
				if part == "receipt" {
					if ad.starts != 1 || len(s.Records) != 0 || len(s.Pending) != 1 || s.Version != before+1 {
						t.Fatal("false receipt")
					}
				} else if s.Version != before || part == "intent" && ad.starts != 0 || part == "sweep" && len(s.Steps.Results) != 2 {
					t.Fatal("partial transaction")
				}
			}
			if part == "denial" || part == "receipt" {
				if ad.stops != 1 {
					t.Fatal("missing stop")
				}
				m.CheckExpiry()
				m.CheckExpiry()
				if ad.stops != 2 {
					t.Fatal("missing or repeated stop", ad.stops)
				}
			}
		})
	}
}

func TestWriterLockIsFinite(t *testing.T) {
	m, opt, _, _, _ := setup(t)
	start := time.Now()
	other, _, _, err := Open(m.disk.dir, opt)
	defer other.Close()
	if !errors.Is(err, bolt.ErrTimeout) || time.Since(start) > 4*time.Second {
		t.Fatal("writer timeout", err)
	}
	if other != nil {
		t.Fatal("second writer")
	}
	if !private(filepath.Join(m.disk.dir, StateFile)) {
		t.Fatal("permissions")
	}
	equalOnDisk(t, m)
}

// An unrelated local write can fail while an urgent revocation waits for
// the journal lock. A denial must never be acknowledged on a failed store,
// but it must still reach the engine and retry an unverified physical close.
func TestDenialQueuedDuringWrite(t *testing.T) {
	for _, kind := range []string{"renew", "sweep"} {
		for _, bad := range []bool{false, true} {
			name := kind
			if bad {
				name += "_write_failed"
			}
			t.Run(name, func(t *testing.T) {
				m, o, a, w, eng := setup(t)
				ready(t, m, a)
				if _, e := m.apply("one", a, w, true); e != nil {
					t.Fatal(e)
				}
				if kind == "sweep" {
					m.Adapter = &cancelEngine{eng}
					k := a.Scope
					k.Object.ResourceID = "retired"
					c := wire.ResourceCommand{Scope: k}
					c.Sign("unused", "cancel", "cancel")
					testkit.Bind(&c)
					if _, e := m.execute("one", c); e != nil {
						t.Fatal(e)
					}
					confirm(t, m, proposed(t, o.Site, wire.Manifest{}, wire.Retain(a.Scope, a.Step, "renew", 0)))
				}
				if bad {
					m.Adapter = failedClose{eng}
				} else {
					m.Adapter = eng
				}
				x := testkit.Deny(a)
				x.DenyRev = 7
				x.Step.TargetRev = 7
				root := x.Step.Root
				root.OpSeq = 121
				x.Step = x.Step.Bind(root, x.Scope, x.Payload())
				if !x.Valid() {
					t.Fatal("invalid stop")
				}
				start, release := make(chan struct{}), make(chan struct{})
				write, res := make(chan error, 1), make(chan error, 1)
				m.disk.beforeCommit = func() error {
					m.disk.beforeCommit = nil
					close(start)
					<-release
					if bad {
						return errors.New("simulated local failure")
					}
					return nil
				}
				go func() {
					var e error
					if kind == "sweep" {
						_, e = m.sweep()
					} else {
						a.Permit.AuthorityRev++
						testkit.Sign(&a, "op-1")
						_, e = m.apply("one", a, w, true)
					}
					write <- e
				}()
				select {
				case <-start:
				case e := <-write:
					t.Fatal("no write", e)
				}
				go func() { _, e := m.restrict("one", o.Site, x); res <- e }()
				until := time.Now().Add(3 * time.Second)
				for m.urgent.Load() == 0 && time.Now().Before(until) {
					runtime.Gosched()
				}
				if m.urgent.Load() == 0 {
					close(release)
					t.Fatal("stop not queued")
				}
				close(release)
				writeErr, stopErr := <-write, <-res
				if bad && (writeErr == nil || stopErr == nil || !m.disk.failed) {
					t.Fatal("unverified success")
				}
				if !bad && stopErr != nil {
					t.Fatal(stopErr)
				}
				if m.data.Floors[x.Scope.Owner.Key()].DeniedThrough != x.DenyRev || eng.stops < 1 {
					t.Fatal("lost denial while queued", eng.stops)
				}
				if _, ok := m.Live(a.Scope, false); ok {
					t.Fatal("not stopped")
				}
				if bad {
					if _, ok := m.failedStops.Load(a.Scope.Key()); !ok {
						t.Fatal("retry missing")
					}
					m.CheckExpiry()
					m.CheckExpiry()
					if eng.stops != 2 {
						t.Fatal("stop retry", eng.stops)
					}
				} else {
					equalOnDisk(t, m)
				}
			})
		}
	}
}

func TestRetiredKeysAndFreePages(t *testing.T) {
	for _, n := range []int{8, 32, 50} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			m, opt, a, w, eng := setup(t)
			ready(t, m, a)
			m.Adapter = &cancelEngine{eng}
			if _, e := m.apply("one", a, w, true); e != nil {
				t.Fatal(e)
			}
			seq := int64(1)
			live := 0
			for round := 0; round < 4; round++ {
				for i := 0; i < n; i++ {
					seq++
					scope := a.Scope
					scope.Object.ResourceID = "cancel-" + strconv.Itoa(i)
					scope.Object.Generation += int64(round)
					c := wire.ResourceCommand{Scope: scope}
					c.Sign("resource-"+strconv.FormatInt(seq, 10), "cancel", "cancel")
					testkit.Bind(&c)
					root := c.Step.Root
					root.OpSeq = seq
					c.Step = c.Step.Bind(root, c.Scope, c.Payload())
					if r, e := m.execute("one", c); e != nil || r.Result != "DONE" {
						t.Fatal(r, e)
					}
				}
				prev := m.data.History.Current
				v, e := wire.NewManifest(opt.Site, prev.BatchNo+1, seq, prev.Digest, []wire.Retained{wire.Retain(a.Scope, a.Step, "renew", 0)})
				if e != nil {
					t.Fatal(e)
				}
				confirm(t, m, v)
				peak := m.disk.db.Stats()
				for i := 0; i < 20 && m.data.History.Cursor != ""; i++ {
					if _, e := m.sweep(); e != nil {
						t.Fatal(e)
					}
				}
				equalOnDisk(t, m)
				count := len(rowVersions(t, m.disk))
				if round == 0 {
					live = count
				}
				s := m.disk.db.Stats()
				if m.data.History.Cursor != "" || len(m.data.Steps.Results) != 1 || len(m.data.Steps.Intents) != 1 || len(m.data.Bundles) != 0 || count != live || s.FreePageN+s.PendingPageN == 0 {
					t.Fatal("retained history or missing free pages")
				}
				t.Log("round", round, "size", n, "live", count, "at_peak_free", peak.FreePageN, "pending", peak.PendingPageN)
				m.logStorage()
			}
		})
	}
}

func TestEvidenceDoesNotConsumeShutdown(t *testing.T) {
	m, opt, a, w, _ := setup(t)
	ready(t, m, a)
	if _, e := m.apply("one", a, w, true); e != nil {
		t.Fatal(e)
	}
	dir := m.disk.dir
	b, e := meter.Open(filepath.Join(dir, "meter"), opt.Site, true)
	if e != nil {
		t.Fatal(e)
	}
	m.Guard = &Guard{Manager: m, Book: b}
	inv := wire.Startup{State: "present", InstanceID: opt.Site.InstanceID, InventoryDigest: wire.Fingerprint("kernel", "state")}
	if e := m.CheckpointWithKernel(inv.InventoryDigest); e != nil {
		t.Fatal(e)
	}
	opt.Ledger = b.Reference()
	b.Close()
	old := inv
	old.InventoryDigest = wire.Fingerprint("kernel", "stale")
	if _, e := CheckBackup(dir, old); e == nil {
		t.Fatal("accepted stale kernel evidence")
	}
	for i := 0; i < 2; i++ {
		check, e := CheckBackup(dir, inv)
		if e != nil || check.Ledger != opt.Ledger || check.Run != m.disk.run.Run || check.Version != m.data.Version {
			t.Fatal(e)
		}
	}
	opt.Initialize = false
	opt.Now += 20
	d, state, offline, e := Open(dir, opt)
	defer d.Close()
	if e != nil || !offline || state.Records[a.Scope.Key()].Authority.Permit.ValidUntil != a.Permit.ValidUntil {
		t.Fatal(offline, e)
	}
}
