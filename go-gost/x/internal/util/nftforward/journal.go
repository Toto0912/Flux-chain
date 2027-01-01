package nftforward

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// MeterBaseline tracks the last kernel counter values and confirmed sequence per (resourceId, meterEpoch).
type MeterBaseline struct {
	Gap          bool   `json:"gap,omitempty"`
	ResourceID   string `json:"resourceId"`
	BindingID    string `json:"bindingId"`
	ServiceName  string `json:"serviceName"`
	MeterEpoch   int64  `json:"meterEpoch"`
	PolicyEpoch  int64  `json:"policyEpoch"`
	LastKernelD  uint64 `json:"lastKernelD"`
	LastKernelU  uint64 `json:"lastKernelU"`
	AccumulatedD uint64 `json:"accumulatedD"`
	AccumulatedU uint64 `json:"accumulatedU"`
	LastSeq      int64  `json:"lastSeq"`
	AckedSeq     int64  `json:"ackedSeq"`
}

// PauseReason constants classify why a persisted item is paused/fenced.
const (
	PauseReasonLeaseExpired      = "LEASE_EXPIRED"
	PauseReasonRestartUnverified = "RESTART_UNVERIFIED"
	PauseReasonClockAnomaly      = "CLOCK_ANOMALY"
	PauseReasonExplicitFence     = "EXPLICIT_FENCE"
	PauseReasonAdminPaused       = "ADMIN_PAUSED"
	PauseReasonPrepared          = "PREPARED"
	PauseReasonProtocolFenced    = "PROTOCOL_FENCED"
)

// PersistedItem wraps a PlanItem with its assigned token and lease expiration timestamp.
type PersistedItem struct {
	Yielded           bool           `json:"yielded,omitempty"`
	CounterIssue      string         `json:"counterIssue,omitempty"`
	Loop              *LoopGuard     `json:"loopGuard,omitempty"`
	Archived          bool           `json:"archived,omitempty"`
	DNS               *DNSData       `json:"dns,omitempty"`
	ProtocolFenced    bool           `json:"protocolFenced,omitempty"`
	Finalized         bool           `json:"finalized,omitempty"`
	PriorDestinations []EndpointAddr `json:"priorDestinations,omitempty"`
	PauseReason       string         `json:"pauseReason,omitempty"`
	LeaseVersion      int            `json:"leaseVersion,omitempty"`
	Item              PlanItem       `json:"item"`
	Token             uint16         `json:"token"`
	State             string         `json:"state"` // "prepared" | "active" | "paused" | "draining"
	LeaseUntil        int64          `json:"leaseUntil"`
}

// LocalState is stored atomically in nft-state.json alongside gost.json, completely separate from GOST services.
type LocalState struct {
	Legacy            *legacySeal              `json:"legacy,omitempty"`
	RecoveryDNS       map[string]retiredDNS    `json:"recoveryDns,omitempty"`
	PendingDNS        map[string]dnsChange     `json:"pendingDns,omitempty"`
	DNSRefreshSeconds int                      `json:"dnsRefreshSeconds,omitempty"`
	LastClockSec      int64                    `json:"lastClockSec,omitempty"`
	Schema            int                      `json:"schema"`
	InstanceID        string                   `json:"instanceId"`
	BootID            string                   `json:"bootId,omitempty"`
	NetNS             string                   `json:"netns,omitempty"`
	SnapshotGen       int64                    `json:"snapshotGen,omitempty"`
	Tokens            []TokenEntry             `json:"tokens,omitempty"`
	Items             map[string]PersistedItem `json:"items,omitempty"`
	FencedTokens      []uint16                 `json:"fencedTokens,omitempty"`
	OwnerFloors       map[string]int64         `json:"ownerFloors,omitempty"`
	OwnerPolicyEpochs map[string]int64         `json:"ownerPolicyEpochs,omitempty"`
	PendingIntents    map[string]IntentRecord  `json:"pendingIntents,omitempty"`
	Commands          map[string]PlanReceipt   `json:"commands,omitempty"`
	Operations        map[string]PlanReceipt   `json:"operations,omitempty"`
	MeterBaselines    map[string]MeterBaseline `json:"meterBaselines,omitempty"`
	PendingBatches    []UsageBatch             `json:"pendingBatches,omitempty"`
	Checksum          string                   `json:"checksum,omitempty"`
}

// JournalStore provides crash-safe atomic persistence for LocalState.
type JournalStore struct {
	mu   sync.Mutex
	path string
}

func NewJournalStore(path string) *JournalStore {
	return &JournalStore{path: path}
}

func (j *JournalStore) Path() string {
	return j.path
}

func (j *JournalStore) Exists() bool {
	if j == nil || j.path == "" {
		return false
	}
	_, err := os.Stat(j.path)
	return err == nil
}

func (j *JournalStore) Load() (LocalState, error) {
	j.mu.Lock()
	defer j.mu.Unlock()

	data, err := os.ReadFile(j.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return LocalState{
				Schema:            2,
				InstanceID:        generateInstanceID(),
				Items:             make(map[string]PersistedItem),
				OwnerFloors:       make(map[string]int64),
				OwnerPolicyEpochs: make(map[string]int64),
				PendingIntents:    make(map[string]IntentRecord),
				Commands:          make(map[string]PlanReceipt),
				Operations:        make(map[string]PlanReceipt),
				MeterBaselines:    make(map[string]MeterBaseline),
			}, nil
		}
		return LocalState{}, err
	}

	data, err = openRecord(j.path, data)
	if err != nil {
		return LocalState{}, err
	}
	var st LocalState
	if err := json.Unmarshal(data, &st); err != nil {
		return LocalState{}, err
	}
	if st.Checksum != "" {
		expected := computeStateChecksum(st)
		if st.Checksum != expected {
			return LocalState{}, errors.New("nftforward: local journal checksum mismatch")
		}
	}
	if st.InstanceID == "" {
		return LocalState{}, errors.New("nftforward: missing local instance identity")
	}
	if st.Items == nil {
		st.Items = make(map[string]PersistedItem)
	}
	if st.OwnerFloors == nil {
		st.OwnerFloors = make(map[string]int64)
	}
	if st.OwnerPolicyEpochs == nil {
		st.OwnerPolicyEpochs = make(map[string]int64)
	}
	if st.PendingIntents == nil {
		st.PendingIntents = make(map[string]IntentRecord)
	}
	if st.Commands == nil {
		st.Commands = make(map[string]PlanReceipt)
	}
	if st.Operations == nil {
		st.Operations = make(map[string]PlanReceipt)
	}
	if len(st.Commands) == 0 && len(st.Operations) > 0 {
		for k, v := range st.Operations {
			st.Commands[k] = v
		}
	}
	if st.MeterBaselines == nil {
		st.MeterBaselines = make(map[string]MeterBaseline)
	}
	return st, nil
}

func (j *JournalStore) Save(st LocalState) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.saveLocked(st, false)
}

func (j *JournalStore) SaveWithBackup(st LocalState) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.saveLocked(st, true)
}

func (j *JournalStore) saveLocked(st LocalState, backup bool) error {
	if err := os.MkdirAll(filepath.Dir(j.path), 0o700); err != nil {
		return err
	}
	if backup {
		if cur, err := os.ReadFile(j.path); err == nil && len(cur) > 0 {
			safe, sealErr := protectRecord(j.path, cur)
			if sealErr != nil {
				return sealErr
			}
			if err := writeFileAtomicSync(j.path+".bak", safe); err != nil {
				return err
			}
		}
	}
	st.LastClockSec = max(st.LastClockSec, time.Now().Unix())
	st.Schema = 2
	st.Checksum = computeStateChecksum(st)
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	raw, err = protectRecord(j.path, raw)
	if err != nil {
		return err
	}
	return writeFileAtomicSync(j.path, raw)
}

func writeFileAtomicSync(target string, data []byte) error {
	dir := filepath.Dir(target)
	tmp, err := os.CreateTemp(dir, filepath.Base(target)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, target); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return syncStateDir(dir)
}

func syncStateDir(dir string) error {
	df, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer df.Close()
	return df.Sync()
}

func computeStateChecksum(st LocalState) string {
	st.Checksum = ""
	raw, _ := json.Marshal(st)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func generateInstanceID() string {
	buf := make([]byte, 4)
	if _, err := rand.Read(buf); err != nil {
		return "fc000001"
	}
	return hex.EncodeToString(buf)
}
