//go:build linux

package main

import (
	"path/filepath"
	"strings"
	"testing"

	n "github.com/go-gost/x/internal/util/nftforward"
)

func TestCommitSurveyDuringCheckpoint(t *testing.T) {
	file := filepath.Join(t.TempDir(), "nft-state.json")
	t.Setenv("FLUXCHAIN_NFT_STATE", file)
	j := n.NewJournalStore(file)
	st, err := j.Load()
	if err != nil {
		t.Fatal(err)
	}
	save := func() {
		t.Helper()
		if err := j.Save(st); err != nil {
			t.Fatal(err)
		}
	}
	save()
	s := &session{journal: &journal{Role: 2, Agent: &nodeFacts{NewInstance: st.InstanceID}}}
	inv := n.StartupInventory()
	if inv.State != "present" || inv.InstanceID != st.InstanceID {
		t.Fatal(inv)
	}

	// Simulate the live process publishing a new checkpoint after the first
	// inventory read. Neither the service instance nor its resource set moved.
	st.SnapshotGen++
	save()
	if next := n.StartupInventory(); next.State != "present" || next.InventoryDigest == inv.InventoryDigest {
		t.Fatal("checkpoint did not change")
	}
	if err := s.checkLiveJournal(inv, false); err == nil || !strings.Contains(err.Error(), "JOURNAL_CHANGED") {
		t.Errorf("activation must still reject the changed snapshot: %v", err)
	}
	if err := s.checkLiveJournal(inv, true); err != nil {
		t.Errorf("commit of the same healthy instance: %v", err)
	}

	s.Agent.Instance = "requires-legacy-archive"
	if err := s.checkLiveJournal(inv, true); err == nil {
		t.Error("missing original archive accepted")
	}
	s.Agent.Instance = ""
	st.InstanceID = "different-instance"
	save()
	if err := s.checkLiveJournal(inv, true); err == nil {
		t.Error("replacement instance accepted")
	}
}
