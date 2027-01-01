package nftforward

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// LegacyArchive is emitted only by the stopped-deployment importer. It has
// no network handler. Its source, installation and inventory are pinned by
// the maintenance batch. The original journal is kept independently.
type LegacyArchive struct {
	Source     string `json:"source"`
	Batch      string `json:"batch"`
	Backup     string `json:"backup"`
	NodeID     int64  `json:"nodeId"`
	InstanceID string `json:"instanceId"`
	Inventory  string `json:"inventory"`
	Stopped    bool   `json:"stopped"`
}
type legacyMember struct {
	Resource   string   `json:"resource"`
	Owner      OwnerRef `json:"owner"`
	Revision   int64    `json:"revision"`
	Token      uint16   `json:"token"`
	MeterEpoch int64    `json:"meterEpoch"`
	Binding    string   `json:"binding"`
}
type legacySeal struct {
	Source  LegacyArchive           `json:"source"`
	Members map[string]legacyMember `json:"members"`
	Digest  string                  `json:"digest"`
}

var errArchive = errors.New("unverified frozen nftables archive")

func member(p PersistedItem) legacyMember {
	it := p.Item
	return legacyMember{it.ResourceID, OwnerRef{it.OwnerKind, it.OwnerID}, it.Generation, p.Token, it.MeterEpoch, it.BindingID}
}
func (s *legacySeal) includes(p PersistedItem) bool {
	if s == nil {
		return false
	}
	m, ok := s.Members[p.Item.ResourceID]
	return ok && m == member(p)
}
func (s *legacySeal) reserved(id string) bool {
	if s == nil {
		return false
	}
	_, ok := s.Members[id]
	return ok
}
func legacyPlan(a LegacyArchive, st LocalState) (legacySeal, error) {
	if !a.Stopped || a.Source != "1.9.9" || a.NodeID < 1 || a.InstanceID == "" || st.InstanceID != a.InstanceID || !wire.ValidBatch(a.Batch) || a.Batch == "new" || a.Backup == "" || a.Inventory == "" || st.Checksum != a.Inventory || st.Legacy != nil || len(st.PendingIntents) > 0 || len(st.PendingDNS) > 0 {
		return legacySeal{}, errArchive
	}
	members, e := legacyMembers(a.NodeID, st)
	if e != nil {
		return legacySeal{}, e
	}
	s := legacySeal{Source: a, Members: members}
	s.Digest = wire.Fingerprint("legacy/v1.9.9", s)
	return s, nil
}
func legacyMembers(node int64, st LocalState) (map[string]legacyMember, error) {
	members := map[string]legacyMember{}
	for id, p := range st.Items {
		m := member(p)
		if id == "" || id != m.Resource || m.Token == 0 || m.Owner.ID <= 0 || m.Revision <= 0 || m.Owner.Kind != "chain" && m.Owner.Kind != "forward" || p.Archived {
			return nil, errArchive
		}
		if p.metered() && (m.MeterEpoch <= 0 || m.Binding == "") {
			return nil, errArchive
		}
		members[id] = m
	}
	for k, b := range st.MeterBaselines {
		m, ok := members[b.ResourceID]
		if !ok || k != fmt.Sprintf("%s:%d", b.ResourceID, b.MeterEpoch) || m.Binding == "" || m.Binding != b.BindingID || m.MeterEpoch != b.MeterEpoch {
			return nil, errArchive
		}
	}
	for _, b := range st.PendingBatches {
		m, ok := members[b.ResourceID]
		if !ok || b.NodeID != node || b.InstanceID != st.InstanceID || m.Binding == "" || m.Binding != b.BindingID || m.MeterEpoch != b.MeterEpoch {
			return nil, errArchive
		}
	}
	return members, nil
}
func legacyFiles(path string) (string, string, string) {
	return path + ".legacy-intent", path + ".legacy-1.9.9", path + ".legacy-confirmed"
}
func archiveRecord(name string, s legacySeal, write bool) error {
	raw, e := os.ReadFile(name)
	if os.IsNotExist(e) && write {
		v, err := json.Marshal(s)
		if err != nil {
			return err
		}
		return writeFileAtomicSync(name, v)
	}
	var prior legacySeal
	if e != nil || json.Unmarshal(raw, &prior) != nil || !reflect.DeepEqual(prior, s) {
		return errArchive
	}
	return nil
}
func verifyArchive(path string, st LocalState) error {
	intent, history, confirmed := legacyFiles(path)
	if st.Legacy == nil {
		for _, name := range []string{intent, history, confirmed} {
			if _, e := os.Lstat(name); !os.IsNotExist(e) {
				return errArchive
			}
		}
		for _, p := range st.Items {
			if p.Archived {
				return errArchive
			}
		}
		return nil
	}
	s := *st.Legacy
	if st.InstanceID != s.Source.InstanceID || archiveRecord(intent, s, false) != nil || archiveRecord(confirmed, s, false) != nil {
		return errArchive
	}
	archived, e := NewJournalStore(history).Load()
	if e != nil {
		return e
	}
	old, e := legacyPlan(s.Source, archived)
	if e != nil || !reflect.DeepEqual(old, s) {
		return errArchive
	}
	for id, p := range st.Items {
		if (s.reserved(id) || p.Archived) && (!p.Archived || !s.includes(p)) {
			return errArchive
		}
	}
	for _, b := range st.PendingBatches {
		if s.reserved(b.ResourceID) {
			return errArchive
		}
	}
	for _, b := range st.MeterBaselines {
		if s.reserved(b.ResourceID) {
			return errArchive
		}
	}
	return nil
}

// IsolateLegacy is retried only while the old installation is stopped.
// No ACK, baseline, sequence or gap is edited in the original copy.
func IsolateLegacy(path string, a LegacyArchive) error {
	return isolateLegacy(path, a, func(string) error { return nil })
}
func isolateLegacy(path string, a LegacyArchive, interrupt func(string) error) error {
	j := NewJournalStore(path)
	if !j.Exists() {
		return errArchive
	}
	pending, e := NewWALStore(path + ".wal").Replay()
	if e != nil || len(pending) > 0 {
		return errArchive
	}
	st, e := j.Load()
	if e != nil {
		return e
	}
	intent, history, confirmed := legacyFiles(path)
	if st.Legacy == nil {
		seal, e := legacyPlan(a, st)
		if e != nil {
			return e
		}
		if e = archiveRecord(intent, seal, true); e != nil {
			return e
		}
		if e = interrupt("intent"); e != nil {
			return e
		}
		if _, e = os.Lstat(history); os.IsNotExist(e) {
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			raw, err = protectRecord(path, raw)
			if err != nil {
				return err
			}
			if e = writeFileAtomicSync(history, raw); e != nil {
				return e
			}
			if e = os.Chmod(history, 0400); e != nil {
				return e
			}
			if e = syncStateDir(filepath.Dir(history)); e != nil {
				return e
			}
		}
		saved, e := NewJournalStore(history).Load()
		if e != nil {
			return e
		}
		v, e := legacyPlan(a, saved)
		if e != nil || !reflect.DeepEqual(v, seal) {
			return errArchive
		}
		if e = interrupt("saved"); e != nil {
			return e
		}
		st.Legacy = &seal
		for id, p := range st.Items {
			p.Archived = true
			st.Items[id] = p
		}
		st.MeterBaselines = map[string]MeterBaseline{}
		st.PendingBatches = nil
		st.SnapshotGen++
		if e = j.Save(st); e != nil {
			return e
		}
		if e = interrupt("isolated"); e != nil {
			return e
		}
		st, e = j.Load()
		if e != nil {
			return e
		}
	}
	if st.Legacy == nil || a != st.Legacy.Source {
		return errArchive
	}
	if e = archiveRecord(confirmed, *st.Legacy, true); e != nil {
		return e
	}
	return verifyArchive(path, st)
}
