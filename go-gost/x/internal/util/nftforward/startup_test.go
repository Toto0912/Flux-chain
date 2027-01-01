package nftforward

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRecoveryReadOnlyInventory(t *testing.T) {
	file := filepath.Join(t.TempDir(), "nft-state.json")
	t.Setenv("FLUXCHAIN_NFT_STATE", file)
	want := func(state string) {
		t.Helper()
		if got := StartupInventory(); got.State != state || state != "present" && got.InstanceID != "" {
			t.Fatalf("%+v", got)
		}
	}
	want("new")
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	j := NewJournalStore(file)
	st := newEmptyLocalState()
	if e := j.Save(st); e != nil {
		t.Fatal(e)
	}
	want("present")
	for _, suffix := range []string{".wal", ".bak"} {
		if e := os.WriteFile(file+suffix, []byte("bad"), 0600); e != nil {
			t.Fatal(e)
		}
		want("unverified")
		if b, e := os.ReadFile(file + suffix); e != nil || string(b) != "bad" {
			t.Fatal("mutated file")
		}
		if e := os.Remove(file + suffix); e != nil {
			t.Fatal(e)
		}
	}
	if e := os.Rename(file, file+".bak"); e != nil {
		t.Fatal(e)
	}
	want("unverified")
}

func TestRecoveryRequiresExactStandbyDomain(t *testing.T) {
	o := OwnerRef{Kind: "chain", ID: 3}
	it := PlanItem{OwnerKind: o.Kind, OwnerID: o.ID, Role: "exit", Generation: 8, ResourceID: "rid", SNAT: "192.0.2.2", Targets: []TargetSpec{{Host: "game.test", IP: "192.0.2.4", Port: 1234}}}
	q := PlanRequest{Owner: o, ExpectedRevision: 8, Revision: 8, RecoveryGeneration: 8}
	old := PersistedItem{Item: it, State: "paused", DNS: &DNSData{}, PauseReason: PauseReasonRestartUnverified}
	old.Item.Paused = true
	live := it
	live.Targets = []TargetSpec{{Host: "game.test", IP: "192.0.2.5", Port: 1234}}
	if !validExitActivation(q, old, it, live) {
		t.Fatal("same standby and checked new address")
	}
	stale := q
	stale.RecoveryGeneration--
	if validExitActivation(stale, old, it, live) {
		t.Fatal("stale generation")
	}
	old.PauseReason = PauseReasonAdminPaused
	if validExitActivation(q, old, it, live) {
		t.Fatal("overrode stop")
	}
	old.PauseReason = PauseReasonLeaseExpired
	old.Item.SNAT = "192.0.2.9"
	if validExitActivation(q, old, it, live) {
		t.Fatal("address change")
	}
}
