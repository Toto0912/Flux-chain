package nftforward

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// IntentRecord represents one append-only WAL entry written before side-effecting kernel/probe operations.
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

func (w *WALStore) Append(rec IntentRecord) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.path == "" {
		return errors.New("nftforward: wal path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(w.path), 0o700); err != nil {
		return err
	}
	rec.Checksum = computeIntentChecksum(rec)
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	raw, err = protectRecord(w.path, raw)
	if err != nil {
		return err
	}
	if st, err := os.Lstat(w.path); err == nil && !st.Mode().IsRegular() {
		return errors.New("unsafe WAL path")
	}
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if err := f.Chmod(0600); err != nil {
		f.Close()
		return err
	}
	_, wErr := f.Write(append(raw, '\n'))
	var sErr error
	if wErr == nil {
		sErr = f.Sync()
	}
	cErr := f.Close()
	if wErr != nil {
		return wErr
	}
	if sErr != nil {
		return sErr
	}
	if cErr != nil {
		return cErr
	}
	return syncStateDir(filepath.Dir(w.path))
}

// Replay reads all WAL entries, verifies each checksum, and returns unresolved PENDING intents.
func (w *WALStore) Replay() (map[string]IntentRecord, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	pending := make(map[string]IntentRecord)
	if w.path == "" {
		return pending, nil
	}
	f, err := os.Open(w.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return pending, nil
		}
		return nil, err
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
			return nil, fmt.Errorf("nftforward: corrupt wal record %d: %w", lineNo, err)
		}
		raw, err := openRecord(w.path, encoded)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, err
		}
		if rec.Checksum == "" || rec.Checksum != computeIntentChecksum(rec) {
			return nil, fmt.Errorf("nftforward: wal checksum mismatch at line %d", lineNo)
		}
		switch rec.State {
		case "PENDING":
			pending[rec.CommandID] = rec
		case "COMMITTED", "ABORTED":
			delete(pending, rec.CommandID)
		default:
			return nil, fmt.Errorf("nftforward: unexpected wal state at record %d", lineNo)
		}
	}
	return pending, nil
}

// Truncate removes the WAL once a full checkpoint has been durably saved.
func (w *WALStore) Truncate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.path == "" {
		return nil
	}
	if err := os.Remove(w.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncStateDir(filepath.Dir(w.path))
}

func computeIntentChecksum(rec IntentRecord) string {
	rec.Checksum = ""
	raw, _ := json.Marshal(rec)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
