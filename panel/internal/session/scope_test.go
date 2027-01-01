package session

import (
	"context"
	"errors"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"testing"
)

func TestReconcilePerScope(t *testing.T) {
	l := newLab(t)
	l.hub.hooks.Admit = func(context.Context, Identity, wire.Hello) (wire.Admission, error) {
		return wire.Admission{Active: true, History: true, InstallationID: "installation", Scope: &wire.AdmissionScope{State: "RECONCILING", ModeEpoch: 1, Revision: 1}}, nil
	}
	a := l.open(t, wire.Features())
	a.ready(t)
	p := l.hub.get(22)
	if p == nil {
		t.Fatal("no control session")
	}
	key := "forward/1"
	for _, kind := range []string{"NftRenewLease", "NftActivatePlan", "AddService", "UpdateService", "ResumeService", "UpdateChains"} {
		if p.allowed(kind, key, 1) {
			t.Fatal(kind)
		}
	}
	for _, kind := range []string{"NftFenceService", "NftInspectPlan", "PauseService", "RestrictAuthority", "SyncAuthority"} {
		if !p.allowed(kind, key, 1) {
			t.Fatal(kind)
		}
	}
	ctx := WithScope(context.Background(), key)
	if e := l.hub.Call(ctx, 22, a.s.ID, "AddService", map[string]string{"name": "candidate"}, nil); !errors.Is(e, wire.ErrRestricted) {
		t.Fatal(e)
	}
	g := wire.AdmissionScope{State: "READY", Ready: []string{key}, ModeEpoch: 1, Revision: 2}
	x := wire.SyncAuthority{Site: wire.Site{NodeID: 22, InstallationID: "installation", InstanceID: "instance"}, Page: wire.Part{BatchID: "ready", SyncRev: 2, Parts: 1, Part: 1, Complete: true, Full: true}, Gate: &g}
	done := make(chan error, 1)
	go func() { done <- l.hub.Call(ctx, 22, a.s.ID, "SyncAuthority", x, nil) }()
	var cmd wire.CommandMessage
	a.read(t, &cmd)
	if cmd.Type != "SyncAuthority" || cmd.ControlSession != a.s.ID {
		t.Fatal(cmd.Type)
	}
	a.response(t, cmd, wire.AuthorityReceipt{Site: x.Site, BatchID: "ready", SyncRev: 2, Complete: true}, "")
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if !p.allowed("AddService", key, 2) || p.allowed("AddService", "forward/2", 2) || p.allowed("AddService", key, 1) {
		t.Fatal("scope or queued command")
	}
	if e := p.advance(wire.AdmissionScope{State: "FROZEN", Revision: 3, ModeEpoch: 2}); e != nil {
		t.Fatal(e)
	}
	if p.allowed("ResumeService", key, 2) || p.allowed("NftRenewLease", key, 3) || p.advance(g) == nil || !p.allowed("NftFenceService", key, 3) {
		t.Fatal("freeze")
	}
}
