package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const deploymentInterval = 10 * time.Minute

type deploymentSetting struct {
	Installation string `json:"installation"`
	Enabled      bool   `json:"enabled"`
}

// This file is only a scan hint. It never enables deletion or supplies proof.
type deploymentProgress struct {
	Installation   string           `json:"installation"`
	After          DeploymentCursor `json:"after"`
	LastFullScanAt int64            `json:"lastFullScanAt"`
}

func (p deploymentProgress) valid(installation string) bool {
	if p.Installation != installation || p.LastFullScanAt < 0 || p.LastFullScanAt > time.Now().UnixMilli() {
		return false
	}
	if p.After == (DeploymentCursor{}) {
		return p.LastFullScanAt > 0
	}
	return p.After.valid()
}

type DeploymentStatus struct {
	// Volatile, to invalidate old browser forms on writes and panel restarts.
	// The settings file stores only installation identity and opt-in.
	revision       string
	Enabled        bool   `json:"enabled"`
	Blocked        string `json:"blocked,omitempty"`
	Scanned        int    `json:"lastScanned"`
	Reclaimed      int    `json:"lastReclaimed"`
	Failures       int    `json:"lastFailures"`
	LastFullScanAt int64  `json:"lastFullScanAt,omitempty"`
}

type deploymentCleanup struct {
	// No other business operation acquires this mutex. Pause waits for at
	// most one short recovery check and commit, not a whole scan.
	mu           sync.Mutex
	installation string
	after        DeploymentCursor
	status       DeploymentStatus
}

func (a *App) deploymentFile() string {
	return filepath.Join(a.Config.StateDir, "deployment-history.json")
}

func (a *App) deploymentProgressFile() string {
	return filepath.Join(a.Config.StateDir, "deployment-history-progress.json")
}

// Opt-in is local to a verified installation and independent of the database
// schema. Missing or unreadable state never implicitly authorizes collection.
func (a *App) loadDeploymentSetting(installation string) {
	d := &a.deploymentCleanup
	d.mu.Lock()
	defer d.mu.Unlock()
	d.installation = installation
	d.after = DeploymentCursor{}
	d.status = DeploymentStatus{revision: wire.ID()}
	raw, e := os.ReadFile(a.deploymentFile())
	if errors.Is(e, os.ErrNotExist) {
		return
	}
	var cfg deploymentSetting
	if e != nil || wire.Strict(raw, &cfg) != nil || cfg.Installation != installation || installation == "" {
		d.status.Blocked = "setting"
		slog.Warn("部署历史设置无法核实，已暂停回收")
		return
	}
	d.status.Enabled = cfg.Enabled
	raw, e = os.ReadFile(a.deploymentProgressFile())
	if errors.Is(e, os.ErrNotExist) {
		return
	}
	var p deploymentProgress
	if e != nil || wire.Strict(raw, &p) != nil || !p.valid(installation) {
		slog.Warn("部署历史扫描进度无法核实，下次从头扫描")
		return
	}
	d.after, d.status.LastFullScanAt = p.After, p.LastFullScanAt
}

func (a *App) deploymentBlock() string {
	if !a.managed || !a.ready.Load() || a.maintenance() || a.CheckLock == nil {
		return "maintenance"
	}
	if a.Receipts != nil {
		s := a.Receipts.Status()
		if s.NeedsPreparation || s.State == "persistence_error" {
			return "rollback"
		}
	}
	return ""
}

func (a *App) DeploymentStatus(ctx context.Context) (DeploymentStatus, error) {
	d := &a.deploymentCleanup
	d.mu.Lock()
	defer d.mu.Unlock()
	out := d.status
	if out.Blocked == "" {
		out.Blocked = a.deploymentBlock()
	}
	if out.Blocked != "" {
		return out, nil
	}
	c, e := store.Allocation(ctx, a.DB, false)
	if e != nil {
		return out, e
	}
	if c.Restore.Held() || c.Installation != d.installation {
		out.Blocked = "restore"
	}
	return out, nil
}

// The local writer has already checked its lock before dispatching a command.
func (a *App) SetDeploymentCleanup(ctx context.Context, enable bool) error {
	return a.setDeploymentCleanup(ctx, enable, "")
}

func (a *App) setDeploymentCleanup(ctx context.Context, enable bool, expected string) error {
	d := &a.deploymentCleanup
	d.mu.Lock()
	defer d.mu.Unlock()
	if expected != "" && (expected != d.status.revision || enable && d.status.Blocked != "") {
		return store.ErrConflict
	}
	if d.installation == "" || a.maintenance() {
		return errors.New("请在正常管理阶段设置部署历史回收")
	}
	if enable {
		if a.deploymentBlock() != "" {
			return errors.New("维护或回退资料尚待核实")
		}
		c, e := store.Allocation(ctx, a.DB, false)
		if e != nil {
			return e
		}
		if c.Restore.Held() || c.Installation != d.installation {
			return store.ErrRestoring
		}
	}
	// Even an unconfirmed write pauses this process. Invalidate any previous
	// approval before changing the live flag, including a same-value CLI write.
	d.status.revision = wire.ID()
	d.status.Enabled = false
	if e := store.Checkpoint(a.deploymentFile(), deploymentSetting{d.installation, enable}); e != nil {
		d.status.Blocked = "setting"
		return errors.New("本进程已暂停部署历史回收，设置未确认写入，请检查面板状态目录并重试")
	}
	d.status.Enabled, d.status.Blocked = enable, ""
	return nil
}

func (a *App) BeforeReceiptRollback(ctx context.Context) error {
	d := &a.deploymentCleanup
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.status.Enabled {
		return errors.New("请先暂停部署历史回收")
	}
	return a.Receipts.BeforeRollback(ctx, a.DB)
}

func (a *App) collectDeployments(ctx context.Context) error {
	d := &a.deploymentCleanup
	d.mu.Lock()
	enabled, after, installation := d.status.Enabled, d.after, d.installation
	revision := d.status.revision
	d.mu.Unlock()
	if !enabled || a.deploymentBlock() != "" {
		return nil
	}
	if e := a.CheckLock(ctx); e != nil {
		return e
	}
	counter, e := store.Allocation(ctx, a.DB, false)
	if e != nil {
		return e
	}
	if counter.Restore.Held() || counter.Installation != installation {
		return nil
	}
	// Read one extra index key to recognize an exact multiple of the batch
	// size without delaying completion until another (empty) scan.
	keys, e := deploymentKeys(ctx, a.DB, after, deploymentBatch+1)
	if e != nil {
		return e
	}
	var next DeploymentCursor
	if len(keys) > deploymentBatch {
		keys = keys[:deploymentBatch]
		next = keys[len(keys)-1].DeploymentCursor
	}
	var scanned, reclaimed, failures, consecutive int
	var complete bool
	defer func() {
		if reclaimed > 0 || failures > 0 {
			slog.Info("部署历史回收", "scanned", scanned, "reclaimed", reclaimed, "errors", failures)
		}
		// Publish batch counters and the sweep time together. A settings
		// change invalidates this run, even if re-enabled immediately.
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.status.revision != revision {
			return
		}
		d.status.Scanned, d.status.Reclaimed, d.status.Failures = scanned, reclaimed, failures
		if complete && ctx.Err() == nil && a.deploymentBlock() == "" {
			a.checkpointDeploymentProgress(next)
		}
	}()
	for _, k := range keys {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		removed, stop, err := a.collectDeployment(ctx, k, counter, revision)
		if stop {
			return err
		}
		scanned++
		if err != nil {
			failures++
			consecutive++
			slog.Warn("部署历史本条未确认，后续重新核查", "kind", k.Kind, "owner", k.ID, "rev", k.Revision)
			if consecutive >= 3 {
				return err
			}
			continue
		}
		consecutive = 0
		if removed {
			reclaimed++
		}
	}
	// Pause/re-enable, loss of writer ownership or a restore fence can
	// interrupt even a page consisting entirely of protected rows.
	if err := a.CheckLock(ctx); err != nil {
		return err
	}
	fresh, err := store.Allocation(ctx, a.DB, false)
	complete = err == nil && !fresh.Restore.Held() && fresh.Installation == installation
	return err
}

// Called with the controller locked, only at a completed page boundary.
// A failed write must not stall the live scan or change the opt-in setting.
func (a *App) checkpointDeploymentProgress(next DeploymentCursor) {
	d := &a.deploymentCleanup
	d.after = next
	if next == (DeploymentCursor{}) {
		d.status.LastFullScanAt = time.Now().UnixMilli()
	}
	progress := deploymentProgress{d.installation, next, d.status.LastFullScanAt}
	if err := store.Checkpoint(a.deploymentProgressFile(), progress); err != nil {
		slog.Warn("部署历史扫描进度写入失败，重启后可能重复核查，请检查面板状态目录")
	}
}

func (a *App) collectDeployment(ctx context.Context, k deploymentKey, c store.Counter, revision string) (removed, stop bool, err error) {
	d := &a.deploymentCleanup
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.status.Enabled || d.status.revision != revision || a.deploymentBlock() != "" {
		return false, true, nil
	}
	// Keep the in-process retry position on a busy owner or interrupted
	// batch. A restart can safely recheck it from the last completed page.
	d.after = k.DeploymentCursor
	guard := &a.rules
	if k.Kind == "chain" {
		guard = &a.chains
	}
	if !guard.claimBackground(k.ID) {
		return false, false, nil
	}
	defer guard.release(k.ID)
	// Keep a busy owner below claimEdit's waiting budget.
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	err = a.DB.Tx(ctx, func(tx *sql.Tx) error {
		p, reason, e := a.inspectDeployment(ctx, tx, c, k, " FOR UPDATE")
		if e != nil || reason != "" {
			return e
		}
		// Serialize the final mutation with arming a restore fence. Do this
		// only after the per-owner proof, never across a scan or a remote call.
		fresh, e := store.Allocation(ctx, tx, true)
		if e != nil {
			return e
		}
		if fresh.Installation != c.Installation || a.deploymentBlock() != "" {
			return store.ErrRestoring
		}
		for _, part := range []struct {
			table    string
			expected int
		}{{"engine_operation_command", p.commands}, {"engine_operation_node", p.nodes}} {
			r, e := tx.ExecContext(ctx, "DELETE FROM "+part.table+" WHERE op_id=?", k.op)
			if e != nil {
				return e
			}
			n, e := r.RowsAffected()
			if e != nil {
				return e
			}
			if n != int64(part.expected) {
				return store.ErrConflict
			}
		}
		if e = store.RequireOne(ctx, tx, `DELETE FROM engine_operation WHERE op_id=? AND owner_kind=? AND owner_id=?
    AND rev=? AND phase='CONFIRMED' AND operation_kind='update' AND retry_at=0 AND claim_until=0`, k.op, k.Kind, k.ID, k.Revision); e != nil {
			return e
		}
		removed = true
		return nil
	})
	return removed && err == nil, errors.Is(err, store.ErrRestoring), err
}
