package billing

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type rotationCheckpoint struct {
	Before       map[string]int64 `json:"before,omitempty"`
	Installation string           `json:"installation"`
	Mode         string           `json:"mode"`
}

type ReceiptStatus struct {
	NeedsPreparation bool   `json:"needsPreparation,omitempty"`
	State            string `json:"state"`
	Error            string `json:"persistenceError,omitempty"`
	InFlight         int    `json:"inFlight"`
	Batches          int64  `json:"batches"`
	ReceiptCounts
	Blocked           int64  `json:"blockedEvents"` // Committed skips since process start, including repeat sweeps.
	Failures          int64  `json:"failures"`
	Timeouts          int64  `json:"timeouts"`
	UnknownCommits    int64  `json:"unknownCommits"`
	LastError         string `json:"lastFailureStage,omitempty"`
	LastFailureStream string `json:"lastFailureStream,omitempty"`
	LastFailureSeq    int64  `json:"lastFailureSeq,omitempty"`
	Consecutive       int64  `json:"consecutiveFailuresOnStream"`
	LastMicros        int64  `json:"lastMicros"`
	MaxMicros         int64  `json:"maxMicros"`
}

// One controller belongs to the panel holding the exclusive DB writer lock.
// Its mutex is never held across SQL, filesystem or network calls.
type ReceiptRotation struct {
	before             map[string]int64
	db                 *store.DB
	fallback           bool
	control            sync.Mutex
	mu                 sync.Mutex
	path, installation string
	paused             bool
	status             ReceiptStatus
}

// If a full or read-only state volume prevents a pause checkpoint, an
// independent stop marker in the existing private configuration survives
// a restart. Never touch MySQL on the normal pause path or in begin().
const receiptPauseMarker = "_fc2_receipt_pause"

func StartReceiptRotation(ctx context.Context, db *store.DB, dir, installation string) *ReceiptRotation {
	s, err := store.One(ctx, db, "SELECT EXISTS(SELECT 1 FROM meter_stream) AS streams, EXISTS(SELECT 1 FROM vite_config WHERE name=?) AS paused", receiptPauseMarker)
	r := OpenReceiptRotation(dir, installation, err == nil && !s.Bool("streams") && !s.Bool("paused"))
	r.db = db
	if err != nil {
		r.paused = true
		r.status.NeedsPreparation = true
		r.status.Error = "数据库暂停标记未核实，已停删，请检查数据库并重启面板"
	} else if s.Bool("paused") {
		r.paused, r.fallback = true, true
		if !r.status.NeedsPreparation {
			r.status.Error = "上次暂停未写入状态目录，已按数据库标记停删，请修复目录后重新执行暂停"
		}
	}
	return r
}

// OpenReceiptRotation defaults to paused on an unrecognised or missing
// checkpoint. Only a verified new installation can start automatically.
func OpenReceiptRotation(dir, installation string, fresh bool) *ReceiptRotation {
	r := &ReceiptRotation{path: filepath.Join(dir, "receipt-rotation.json"), installation: installation, paused: true}
	if dir == "" || installation == "" {
		r.status.NeedsPreparation = true
		r.status.Error = "缺少面板状态目录或安装标识"
		return r
	}
	b, err := os.ReadFile(r.path)
	var v rotationCheckpoint
	switch {
	case errors.Is(err, os.ErrNotExist):
		if fresh {
			_ = r.SetPaused(false)
		} else {
			r.status.NeedsPreparation = true
		}
	case err != nil || wire.Strict(b, &v) != nil || v.Installation != installation || v.Mode != "paused" && v.Mode != "active" && v.Mode != "legacy":
		r.status.NeedsPreparation = true
		r.status.Error = "回执轮转开关无法核实，已暂停清理"
	case v.Mode == "legacy":
		r.before = v.Before
		r.status.NeedsPreparation = true
	default:
		r.paused = v.Mode == "paused"
	}
	return r
}

func (r *ReceiptRotation) Status() ReceiptStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	x := r.status
	switch {
	case x.Error != "":
		x.State = "persistence_error"
	case x.NeedsPreparation:
		x.State = "unverified"
	case r.paused && x.InFlight > 0:
		x.State = "stopping"
	case r.paused:
		x.State = "paused"
	default:
		x.State = "active"
	}
	return x
}

// Stop admission before checkpointing. A resume requires a successful
// durable write. On failure leave admission closed and return the error.
func (r *ReceiptRotation) SetPaused(pause bool) error {
	r.control.Lock()
	defer r.control.Unlock()
	r.mu.Lock()
	if r.status.NeedsPreparation {
		r.mu.Unlock()
		return errors.New("旧库保护范围尚未核实，保持暂停，请核对状态文件并重启复查")
	}
	if !pause && r.status.Error != "" {
		r.mu.Unlock()
		return errors.New("请修复状态目录并先成功执行暂停，再显式恢复")
	}
	if !pause && r.status.InFlight != 0 && r.paused {
		r.mu.Unlock()
		return errors.New("上一批回执仍在提交，请稍后恢复")
	}
	if !pause && !r.paused {
		r.mu.Unlock()
		return nil
	}
	r.paused = true
	r.mu.Unlock()
	mode := "active"
	if pause {
		mode = "paused"
	}
	err := store.Checkpoint(r.path, rotationCheckpoint{Installation: r.installation, Mode: mode})
	var problem string
	if err != nil {
		problem = "轮转开关未持久化，当前进程已停删，请修复状态目录并重新执行暂停"
	}
	if r.db != nil && (err != nil || r.fallback) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err != nil {
			// A failed COMMIT may still have stored the marker. Clear it
			// only after a durable paused checkpoint, never on resume.
			r.fallback = true
			_, e := r.db.ExecContext(ctx, "INSERT INTO vite_config(name,value,time) SELECT ?,?,? FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM vite_config WHERE name=?)", receiptPauseMarker, r.installation, time.Now().UnixMilli(), receiptPauseMarker)
			if e != nil {
				problem += "。数据库也未确认暂停，请勿重启面板"
			} else {
				problem += "。数据库已记录紧急停删"
			}
		} else if _, e := r.db.ExecContext(ctx, "DELETE FROM vite_config WHERE name=?", receiptPauseMarker); e != nil {
			problem = "本地已暂停，数据库紧急停删标记未清除，请核实后重新执行暂停"
		} else {
			r.fallback = false
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if problem != "" {
		r.status.Error = problem
		return errors.New(problem)
	}
	r.status.Error = ""
	r.paused = pause
	return nil
}

func (r *ReceiptRotation) begin() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.paused {
		return false
	}
	r.status.InFlight++
	return true
}

// An attempted delete is never counted as successful before COMMIT.
func (r *ReceiptRotation) finish(key string, seq int64, started time.Time, out receiptBatchResult, err error) {
	r.mu.Lock()
	s := &r.status
	s.InFlight--
	s.Batches++
	s.LastMicros = time.Since(started).Microseconds()
	s.MaxMicros = max(s.MaxMicros, s.LastMicros)
	if err == nil {
		s.ReceiptCounts.Add(out.ReceiptCounts)
		if out.blockedReason != "" {
			s.Blocked++
		}
		if s.LastFailureStream == key {
			s.Consecutive = 0
		}
		r.mu.Unlock()
		return
	}
	s.Failures++
	if s.LastFailureStream != key {
		s.Consecutive = 0
	}
	s.Consecutive++
	s.LastFailureStream = key
	s.LastFailureSeq = seq
	s.LastError = out.stage
	if errors.Is(err, store.ErrCommit) {
		s.UnknownCommits++
		s.LastError = "commit_unknown"
	}
	if errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) {
		s.Timeouts++
	}
	stage, elapsed, consecutive, timeoutCount := s.LastError, s.LastMicros, s.Consecutive, s.Timeouts
	r.mu.Unlock()
	head := seq
	if out.advance {
		head--
	}
	receiptWarning(key, seq, head, "receipt cleanup "+stage+" failed", "elapsed_us=", elapsed, " checked=", out.Checked, " eligible=", out.Eligible, " consecutive=", consecutive, " timeouts=", timeoutCount, " 请核查提交结果，连续失败时执行 panel receipts pause")
}
