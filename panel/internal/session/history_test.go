package session

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/testkit"
)

func TestHistoryNegotiationAndReconnect(t *testing.T) {
	l := newLab(t)
	l.hub.hooks.Admit = func(_ context.Context, _ Identity, h wire.Hello) (wire.Admission, error) {
		if !wire.Has(h.Features, wire.HistoryCapability) {
			return wire.Admission{}, nil
		}
		return wire.Admission{Active: true, History: true, InstallationID: "station", Scope: &wire.AdmissionScope{State: "RECONCILING", Revision: 1, ModeEpoch: 1}}, nil
	}
	site := wire.Site{InstallationID: "station", NodeID: 22, InstanceID: "test-instance"}
	old := l.open(t, slices.DeleteFunc(wire.Features(), func(s string) bool { return s == wire.HistoryCapability }))
	var denied wire.Admission
	old.read(t, &denied)
	if denied.Active || denied.History {
		t.Fatal("legacy accepted")
	}
	old.conn.Close()
	const n int64 = 9007199254740993
	sample, _ := testkit.Sample()
	sample.Scope.Object.Site = site
	var keep []wire.Retained
	for i := 0; i < 1700; i++ {
		sample.Scope.Object.ResourceID = fmt.Sprint(i)
		testkit.Sign(&sample, "deployment")
		sample.Step = sample.Step.Bind(wire.Root{OpSeq: n, RootDigest: sample.Step.RootDigest}, sample.Scope, sample.Payload())
		keep = append(keep, wire.Retain(sample.Scope, sample.Step, "renew", 0))
	}
	m, e := wire.NewManifest(site, 3, n, wire.Fingerprint("prev", 1), keep)
	if e != nil {
		t.Fatal(e)
	}
	pages, e := m.Split()
	if e != nil || len(pages) < 2 {
		t.Fatal(e, len(pages))
	}
	var parts wire.Assembly
	call := func(a *agent, q wire.ReclaimAuthority, lose bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		var answer wire.ReclaimReceipt
		done := make(chan error, 1)
		go func() { done <- l.hub.Call(ctx, 22, a.s.ID, wire.ReclaimKind, q, &answer) }()
		var cmd wire.CommandMessage
		a.read(t, &cmd)
		var got wire.ReclaimAuthority
		if cmd.Validate(a.s.ID, wire.Features()) != nil || cmd.Validate(a.s.ID, []string{wire.ReconcileFeature}) == nil || wire.Convert(cmd.Data, &got) != nil || got.Header == nil || *got.Header != m.Boundary || !slices.Equal(got.Keep, q.Keep) {
			t.Fatal("wire drift")
		}
		all, e := parts.Add(a.s.ID, got)
		if e != nil {
			t.Fatal(e)
		}
		if lose {
			a.conn.Close()
			if <-done == nil {
				t.Fatal("loss became terminal")
			}
			return
		}
		out := wire.ReclaimReceipt{Site: site, Result: "PART", Part: got.Part, PageDigest: got.PageDigest}
		if all != nil {
			if all.Digest != m.Digest || !all.Valid() {
				t.Fatal("manifest")
			}
			out = wire.ReclaimReceipt{Site: site, Result: wire.Committed, Applied: &wire.Checkpoint{Boundary: m.Boundary, Commit: n}}
		}
		a.response(t, cmd, out, "")
		if e := <-done; e != nil || answer.Result != out.Result || out.Applied != nil && (answer.Applied == nil || *answer.Applied != *out.Applied) {
			t.Fatal(e, answer)
		}
	}
	open := func() *agent {
		a := l.open(t, wire.Features())
		a.ready(t)
		p := l.hub.get(22)
		if p.allowed(wire.ReclaimKind, "", 1) {
			t.Fatal("reconciling")
		}
		if e := p.advance(wire.AdmissionScope{State: "READY", Ready: []string{"forward/1"}, ModeEpoch: 1, Revision: 2}); e != nil {
			t.Fatal(e)
		}
		return a
	}
	call(open(), pages[0], true)
	a := open()
	if v, e := parts.Add(a.s.ID, pages[1]); v != nil || e == nil {
		t.Fatal("joined different connections")
	}
	for _, q := range pages {
		call(a, q, false)
	}
	for _, state := range []string{"FROZEN", "TAKEOVER", "RECONCILING"} {
		if (wire.AdmissionScope{Revision: 2, ModeEpoch: 1, State: state}).CanSend(wire.ReclaimKind, "", 2, wire.Features()) {
			t.Fatal(state)
		}
	}
}
