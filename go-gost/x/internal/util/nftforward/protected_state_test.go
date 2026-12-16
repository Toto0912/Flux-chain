package nftforward

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestLegacyStateSealAndMissingKeyFailClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	item := PersistedItem{Item: PlanItem{ResourceID: "s", TargetHealth: &healthSettings{UDPEchoKey: "test-secret-must-not-persist"}}}
	st := newEmptyLocalState()
	st.Items["s"] = item
	st.Checksum = computeStateChecksum(st)
	rec := IntentRecord{CommandID: "x", State: "COMMITTED", NewItems: []PersistedItem{item}}
	rec.Checksum = computeIntentChecksum(rec)
	for suffix, v := range map[string]any{"": st, ".bak": st, ".wal": rec} {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path+suffix, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	j := NewJournalStore(path)
	first := NewCoordinator(nil, j, nil)
	if first.journalCorrupt {
		t.Fatal(first.journalErr)
	}
	for _, suffix := range []string{"", ".bak", ".wal"} {
		raw, err := os.ReadFile(path + suffix)
		if err != nil || bytes.Contains(raw, []byte("test-secret")) || !bytes.Contains(raw, []byte("sealedNftV1")) {
			t.Fatalf("unprotected %q %v", suffix, err)
		}
	}
	restored := NewCoordinator(nil, j, nil)
	if restored.journalCorrupt || restored.state.Items["s"].Item.TargetHealth.UDPEchoKey != item.Item.TargetHealth.UDPEchoKey {
		t.Fatal("sealed state did not round trip")
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(filepath.Join(dir, ".nft-state.key")); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(path + ".wal"); err != nil {
		t.Fatal(err)
	}
	failed := NewCoordinator(nil, j, nil)
	after, err := os.ReadFile(path)
	if err != nil || !failed.journalCorrupt || !bytes.Equal(before, after) {
		t.Fatal("missing state key treated as a fresh installation")
	}
}
