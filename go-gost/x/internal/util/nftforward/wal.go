package nftforward

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

// IntentRecord represents one WAL entry written before side-effecting kernel/probe operations.
type IntentRecord struct {
	InstanceID      string                   `json:"instanceId,omitempty"`
	CommandID       string                   `json:"commandId"`
	Action          string                   `json:"action"`
	OperationID     string                   `json:"operationId,omitempty"`
	Owner           OwnerRef                 `json:"owner"`
	Revision        int64                    `json:"revision"`
	PolicyEpoch     int64                    `json:"policyEpoch"`
	RequestDigest   string                   `json:"requestDigest"`
	CreatedAt       int64                    `json:"createdAt"`
	State           string                   `json:"state"` // "PENDING" | "COMMITTED" | "ABORTED"
	AllocatedTokens map[string]uint16        `json:"allocatedTokens,omitempty"`
	NewItems        []PersistedItem          `json:"newItems,omitempty"`
	PrevItems       map[string]PersistedItem `json:"prevItems,omitempty"`
	ResourceIDs     []string                 `json:"resourceIds,omitempty"`
	LastChunk       int                      `json:"lastChunk,omitempty"`
	Checksum        string                   `json:"checksum,omitempty"`
}

// WALStore persists intent records as checksummed JSONL lines with fsync before execution.
type WALStore struct {
	mu   sync.Mutex
	path string
}

func NewWALStore(path string) *WALStore {
	return &WALStore{path: path}
}

func (w *WALStore) Path() string {
	return w.path
}

func (p IntentRecord) samePlan(next IntentRecord) bool {
	if (p.InstanceID != "" && p.InstanceID != next.InstanceID) || p.Owner != next.Owner || p.CommandID != next.CommandID ||
		p.OperationID != next.OperationID || p.Action != next.Action || p.Revision != next.Revision || p.PolicyEpoch != next.PolicyEpoch ||
		p.RequestDigest != next.RequestDigest || !maps.Equal(p.AllocatedTokens, next.AllocatedTokens) || len(p.NewItems) != len(next.NewItems) {
		return false
	}
	for i, old := range p.NewItems {
		it := next.NewItems[i]
		if old.Token != it.Token || old.LeaseVersion != it.LeaseVersion || ComputePlanDigest([]PlanItem{old.Item}) != ComputePlanDigest([]PlanItem{it.Item}) {
			return false
		}
	}
	return true
}

// recoveryDigest compares the actual staged payload, not just the supplied
// request digest. Attempt timestamps and candidate deadlines are recomputed
// on every attempt. Pending resources are always fenced during recovery.
func recoveryDigest(rec IntentRecord) string {
	rec.CreatedAt = 0
	rec.NewItems = slices.Clone(rec.NewItems)
	for i := range rec.NewItems {
		rec.NewItems[i].LeaseUntil = 0
	}
	return computeIntentChecksum(rec)
}

// Append accepts the original JSONL protocol but keeps only unresolved
// records. Read the durable proof before reusing it, including on restart.
// In particular an in-memory retry cannot excuse a failed first write.
func (w *WALStore) Append(rec IntentRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.path == "" || rec.CommandID == "" {
		return errors.New("missing WAL path or command")
	}
	pending, lines, err := w.readLocked()
	if err != nil {
		return err
	}
	if old, ok := pending[rec.CommandID]; ok && !old.samePlan(rec) {
		return errors.New("pending WAL command changed")
	}
	switch rec.State {
	case "PENDING":
		if prior, ok := pending[rec.CommandID]; ok && lines == len(pending) && recoveryDigest(prior) == recoveryDigest(rec) {
			// A previous rename may have succeeded while the directory sync failed.
			return syncStateDir(filepath.Dir(w.path))
		}
		pending[rec.CommandID] = rec
	case "ABORTED", "COMMITTED":
		delete(pending, rec.CommandID)
	default:
		return errors.New("unexpected WAL state")
	}
	return w.replaceLocked(pending)
}

// Once a full checkpoint is durable it is authoritative even if replacement
// fails. mergePending ignores already completed or cancelled commands.
func (w *WALStore) checkpoint(pending map[string]IntentRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.replaceLocked(pending)
}

func (w *WALStore) replaceLocked(pending map[string]IntentRecord) error {
	if w.path == "" {
		return nil
	}
	if err := w.checkPath(); err != nil {
		return err
	}
	if len(pending) == 0 {
		if err := os.Remove(w.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return syncStateDir(filepath.Dir(w.path))
	}
	if err := os.MkdirAll(filepath.Dir(w.path), 0700); err != nil {
		return err
	}
	var data bytes.Buffer
	for _, id := range sortedKeys(pending) {
		rec := pending[id]
		if rec.State != "PENDING" || rec.CommandID != id {
			return errors.New("invalid unresolved WAL intent")
		}
		rec.Checksum = computeIntentChecksum(rec)
		line, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		line, err = protectRecord(w.path, line)
		if err != nil {
			return err
		}
		data.Write(line)
		data.WriteByte('\n')
	}
	return writeFileAtomicSync(w.path, data.Bytes())
}

func (w *WALStore) checkPath() error {
	st, err := os.Lstat(w.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() {
		return errors.New("unsafe WAL path")
	}
	return nil
}

// Replay reads all WAL entries, verifies each checksum, and returns unresolved PENDING intents.
func (w *WALStore) Replay() (map[string]IntentRecord, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	pending, _, err := w.readLocked()
	return pending, err
}

func (w *WALStore) readLocked() (pending map[string]IntentRecord, lines int, err error) {
	pending = make(map[string]IntentRecord)
	if w.path == "" {
		return pending, lines, nil
	}
	if err := w.checkPath(); err != nil {
		return nil, 0, err
	}
	f, err := os.Open(w.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return pending, lines, nil
		}
		return nil, 0, err
	}
	defer f.Close()

	// An intent covers the entire batch, which may exceed a scanner's line limit.
	dec := json.NewDecoder(f)
	for lineNo := 1; ; lineNo++ {
		var rec IntentRecord
		var encoded json.RawMessage
		if err := dec.Decode(&encoded); err == io.EOF {
			break
		} else if err != nil {
			return nil, 0, fmt.Errorf("nftforward: corrupt wal record %d: %w", lineNo, err)
		}
		raw, err := openRecord(w.path, encoded)
		if err != nil {
			return nil, 0, err
		}
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, 0, err
		}
		if rec.Checksum == "" || rec.Checksum != computeIntentChecksum(rec) {
			return nil, 0, fmt.Errorf("nftforward: wal checksum mismatch at line %d", lineNo)
		}
		lines++
		switch rec.State {
		case "PENDING":
			pending[rec.CommandID] = rec
		case "COMMITTED", "ABORTED":
			delete(pending, rec.CommandID)
		default:
			return nil, 0, fmt.Errorf("nftforward: unexpected wal state at record %d", lineNo)
		}
	}
	return pending, lines, nil
}

// Truncate removes the WAL once a full checkpoint has been durably saved.
func (w *WALStore) Truncate() error {
	return w.checkpoint(nil)
}

func computeIntentChecksum(rec IntentRecord) string {
	rec.Checksum = ""
	raw, _ := json.Marshal(rec)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
