package authority

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
)

// A persistent test double stands for an already visible engine effect.
// Across processes there may be only one create and one meter binding.
type restartEngine struct {
	*fakeEngine
	phase, dir string
	observed   bool
}

func (e *restartEngine) ReadBack(a wire.Authority) bool {
	e.reads++
	b, err := os.ReadFile(filepath.Join(e.dir, "engine"))
	if err == nil {
		e.observed = string(b) == a.Step.CommandID+" "+a.Meters[0].BindingID
		return e.observed
	}
	return os.IsNotExist(err)
}
func (e *restartEngine) Install(a wire.Authority, w wire.Wallet, until int64, check func() bool) (string, error) {
	if !check() {
		return "", wire.ErrRestricted
	}
	if e.phase == "after-intent" {
		os.Exit(77)
	}
	if e.observed {
		return "live", nil
	}
	f, err := os.OpenFile(filepath.Join(e.dir, "engine"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	_, err = f.WriteString(a.Step.CommandID + " " + a.Meters[0].BindingID)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return "", err
	}
	e.starts++
	if e.phase == "after-effect" {
		os.Exit(77)
	}
	return "live", nil
}

func cancelled(a wire.Authority, i int) wire.ResourceCommand {
	s := a.Scope
	s.Object.ResourceID = "retired-" + strconv.Itoa(i)
	x := wire.ResourceCommand{Scope: s}
	x.Sign("gone-"+strconv.Itoa(i), "cancel", "cancel")
	testkit.Bind(&x)
	return x
}
func controlStartup() Startup {
	a, _ := testkit.Sample()
	return Startup{Site: a.Scope.Object.Site, Now: testkit.At, Boot: "restart", Ledger: "meter", ClockTrusted: true}
}
func crashPoint(t *testing.T, phase string) {
	t.Helper()
	if err := os.Mkdir("site", 0700); err != nil {
		t.Fatal(err)
	}
	op := controlStartup()
	op.Initialize = true
	d, s, _, err := Open("site", op)
	if err != nil {
		t.Fatal(err)
	}
	engine := &restartEngine{fakeEngine: &fakeEngine{}, dir: "site", phase: phase}
	m := New(d, s, engine)
	m.Clock = func() int64 { return testkit.At + 2 }
	if err = m.Session("one", op.Site); err != nil {
		t.Fatal(err)
	}
	a, w := testkit.Sample()
	ready(t, m, a)
	if _, err = m.apply("one", a, w, true); err != nil {
		t.Fatal(err)
	}
	if phase == "after-receipt" {
		os.Exit(77)
	}
	m.Adapter = &cancelEngine{engine.fakeEngine}
	for i := 0; i < 40; i++ {
		if _, err = m.execute("one", cancelled(a, i)); err != nil {
			t.Fatal(err)
		}
	}
	v := proposed(t, op.Site, wire.Manifest{}, wire.Retain(a.Scope, a.Step, "renew", 0))
	if phase == "before-boundary" {
		d.beforeCommit = func() error { os.Exit(77); return nil }
	}
	if _, err = submit(t, m, v); err != nil {
		t.Fatal(err)
	}
	if phase == "after-boundary" {
		os.Exit(77)
	}
	confirm(t, m, v)
	if n, e := m.sweep(); e != nil || n != 32 {
		t.Fatal(n, e)
	}
	if phase == "during-sweep" {
		d.beforeCommit = func() error { os.Exit(77); return nil }
		_, _ = m.sweep()
	}
	t.Fatal("did not reach crash point")
}

func TestControlProcessRecovery(t *testing.T) {
	if n := len(os.Args); n >= 3 && os.Args[n-2] == "--control-crash" {
		crashPoint(t, os.Args[n-1])
		return
	}
	for _, step := range []string{"after-intent", "after-effect", "after-receipt", "before-boundary", "after-boundary", "during-sweep"} {
		t.Run(step, func(t *testing.T) {
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(exe, "-test.run=^TestControlProcessRecovery$", "--", "--control-crash", step)
			cmd.Dir = t.TempDir()
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 77 {
				t.Fatalf("unexpected exit: %v %s", err, output)
			}
			op := controlStartup()
			op.Now += 12000
			dir := filepath.Join(cmd.Dir, "site")
			d, s, restore, err := Open(dir, op)
			if err != nil || restore {
				t.Fatal(err, restore)
			}
			defer d.Close()
			engine := &restartEngine{fakeEngine: &fakeEngine{}, dir: dir}
			m := New(d, s, engine)
			m.Clock = func() int64 { return op.Now }
			if err = m.Session("one", op.Site); err != nil {
				t.Fatal(err)
			}
			a, w := testkit.Sample()
			ready(t, m, a)
			equalOnDisk(t, m)
			switch step {
			case "after-intent", "after-effect", "after-receipt":
				id := a.Step.CommandID
				prev := s.Steps.Results[id]
				old := s.Pending[id]
				if step == "after-receipt" {
					if prev.Result != "APPLIED" || len(s.Pending) != 0 {
						t.Fatal("missing final outcome")
					}
				} else if old.Grant == nil || old.Grant.Step != a.Step || old.Until <= 0 || prev.Result != "PENDING" {
					t.Fatal("missing intent")
				}
				r, e := m.apply("one", a, w, true)
				if e != nil || r.Result != "APPLIED" || r.AppliedUntil != a.Permit.ValidUntil || engine.reads != 1 {
					t.Fatal(e, r.AppliedUntil, engine.reads)
				}
				if (engine.starts == 1) != (step == "after-intent") || engine.starts > 1 {
					t.Fatal("repeated installation")
				}
				if step == "after-receipt" && (r.Proof != prev.Proof || m.data.Version != s.Version) {
					t.Fatal("unnecessary commit")
				}
				op.Now = r.AppliedUntil + 1
				if _, e = m.apply("one", a, w, true); e == nil {
					t.Fatal("expired receipt reactivated")
				}
			default:
				m.Adapter = &cancelEngine{engine.fakeEngine}
				v := proposed(t, op.Site, wire.Manifest{}, wire.Retain(a.Scope, a.Step, "renew", 0))
				if step == "before-boundary" {
					if s.History.Commit != 0 || len(s.Steps.Results) != 41 {
						t.Fatal("partial close")
					}
				} else {
					if s.History.Current.Digest == "" || s.History.Commit == 0 {
						t.Fatal("lost boundary")
					}
					v = s.History.Current
					if step == "during-sweep" {
						if len(s.Steps.Results) != 9 || !s.History.Confirmed || s.History.Cursor == "" {
							t.Fatal("partial sweep")
						}
					} else if s.History.Confirmed || len(s.Steps.Results) != 41 {
						t.Fatal("premature sweep")
					}
					x := cancelled(a, 0)
					if reply, e := m.execute("one", x); e != nil || !reply.ClosedFor(x.Scope, x.Step) {
						t.Fatal("replayed removed operation", e)
					}
				}
				confirm(t, m, v)
				for i := 0; i < 10 && m.data.History.Cursor != ""; i++ {
					if _, err = m.sweep(); err != nil {
						t.Fatal(err)
					}
				}
				if len(m.data.Steps.Results) != 1 || len(m.data.Bundles) != 0 || m.data.History.Cursor != "" {
					t.Fatal("collection did not resume")
				}
			}
			equalOnDisk(t, m)
		})
	}
}
