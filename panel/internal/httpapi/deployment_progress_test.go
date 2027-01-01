//go:build dbtest

package httpapi

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

// Removed forwards sort before live chains and must remain protected.
func (h *editHistory) archivedForward(id int64) {
	h.exec("INSERT INTO engine_operation (op_id,owner_kind,owner_id,rev,operation_kind,phase) VALUES(?, 'forward', ?, 1,'create','CONFIRMED')", fmt.Sprintf("archived-%d", id), id)
}

func TestDeploymentHistoryRestart(t *testing.T) {
	h := historyFixture(site(t, "deployment_cursor"), true)
	h.deploy("create")
	for i := 0; i < 9; i++ {
		h.edit()
	}
	for i := 0; i < deploymentBatch; i++ {
		h.archivedForward(int64(300000 + i))
	}
	h.setupCleanup(t)
	h.must(h.SetDeploymentCleanup(h.ctx, true))
	state := func() Row { return h.adminAPI("config/deployments/status", nil, 0).row() }
	revision := state().S("revision")
	h.must(h.collectDeployments(h.ctx))
	page := state()
	if page.I("lastScanned") != 32 || page.I("lastReclaimed") != 0 || page.I("lastFullScanAt") != 0 || page.S("revision") != revision {
		t.Fatal("the first page isn't a full scan or a settings update", page)
	}
	preview, e := h.PreviewDeployments(h.ctx, DeploymentCursor{})
	h.must(e)
	if preview.Next == nil || preview.Skipped["removedOwner"] != 32 {
		t.Fatal(preview)
	}
	tail, e := h.PreviewDeployments(h.ctx, *preview.Next)
	h.must(e)
	if tail.Scanned != 10 || tail.Eligible != 1 {
		t.Fatal(tail)
	}

	// Pause, create a new controller on the same installation and resume.
	h.must(h.SetDeploymentCleanup(h.ctx, false))
	restarted, e := New(h.DB, h.Config)
	h.must(e)
	t.Cleanup(restarted.Close)
	restarted.ready.Store(true)
	restarted.managed, restarted.CheckLock = true, h.CheckLock
	restarted.loadDeploymentSetting("lab")
	h.must(restarted.collectDeployments(h.ctx))
	if restarted.deploymentCleanup.status.Enabled || restarted.deploymentCleanup.after != *preview.Next {
		t.Fatal("pause or preview changed the saved position")
	}
	h.archivedForward(300100) // before the saved key, visible on the next sweep
	h.must(restarted.SetDeploymentCleanup(h.ctx, true))
	h.must(restarted.collectDeployments(h.ctx))
	end, e := restarted.DeploymentStatus(h.ctx)
	h.must(e)
	if end.Scanned != 10 || end.Reclaimed != 1 || end.Failures != 0 || end.LastFullScanAt <= 0 || h.int("SELECT COUNT(*) FROM engine_operation") != 42 || h.int("SELECT COUNT(*) FROM engine_operation WHERE owner_kind='forward'") != 33 {
		t.Fatal("did not resume at the chain or lost protected records", end)
	}
	h.loadDeploymentSetting("lab")
	s := state()
	if s.I("lastFullScanAt") != end.LastFullScanAt || s.I("lastScanned") != 0 || s.S("revision") == revision {
		t.Fatal(s)
	}
	h.must(h.collectDeployments(h.ctx))
	if h.deploymentCleanup.after.ID != 300001 || state().I("lastFullScanAt") != end.LastFullScanAt {
		t.Fatal("newest owner not included after wrap")
	}
}

func TestDeploymentHistoryProgressRecovery(t *testing.T) {
	h := historyFixture(site(t, "deployment_recover"), false)
	h.setupCleanup(t)
	h.must(h.SetDeploymentCleanup(h.ctx, true))
	path := h.deploymentProgressFile()
	settings, err := os.ReadFile(h.deploymentFile())
	h.must(err)
	for _, bad := range []string{
		"truncated", `{"installation":"other","after":{"kind":"chain","id":1,"revision":2},"lastFullScanAt":99}`,
		`{"installation":"lab","after":{"kind":"forward","id":-1,"revision":2},"lastFullScanAt":99}`,
	} {
		h.must(os.WriteFile(path, []byte(bad), 0600))
		h.loadDeploymentSetting("lab")
		d := &h.deploymentCleanup
		if !d.status.Enabled || d.after != (DeploymentCursor{}) || d.status.LastFullScanAt != 0 || d.status.Blocked != "" {
			t.Fatal("invalid progress affected approval", bad)
		}
	}
	h.must(os.Remove(path))
	h.loadDeploymentSetting("lab")
	for i := 1; i <= deploymentBatch; i++ {
		h.archivedForward(int64(i))
	}
	h.must(h.collectDeployments(h.ctx))
	completed := h.deploymentCleanup.status.LastFullScanAt
	if completed == 0 || h.deploymentCleanup.after != (DeploymentCursor{}) {
		t.Fatal("exact batch boundary not recorded")
	}
	h.loadDeploymentSetting("other")
	if h.deploymentCleanup.status.Enabled || h.deploymentCleanup.status.LastFullScanAt != 0 {
		t.Fatal("cross-installation progress or approval")
	}
	h.loadDeploymentSetting("lab")
	if h.deploymentCleanup.status.LastFullScanAt != completed {
		t.Fatal("missing completed sweep")
	}
	after, e := os.ReadFile(h.deploymentFile())
	h.must(e)
	if !bytes.Equal(settings, after) {
		t.Fatal("worker rewrote approval")
	}
}

func TestDeploymentHistoryProgressHolds(t *testing.T) {
	h := historyFixture(site(t, "deployment_holds"), false)
	for i := 1; i <= deploymentBatch+1; i++ {
		h.archivedForward(int64(i))
	}
	h.setupCleanup(t)
	h.must(h.SetDeploymentCleanup(h.ctx, true))
	path := h.deploymentProgressFile()
	// A failed progress write does not touch the switch or stall the live scan.
	h.must(os.Mkdir(path, 0700))
	h.must(h.collectDeployments(h.ctx))
	if !h.deploymentCleanup.status.Enabled || h.deploymentCleanup.after.ID != 2 {
		t.Fatal("lost live progress")
	}
	h.must(os.Remove(path))
	h.must(h.collectDeployments(h.ctx))
	if h.deploymentCleanup.status.Scanned != 1 || h.deploymentCleanup.status.LastFullScanAt == 0 {
		t.Fatal("did not retry progress checkpoint")
	}
	h.must(h.collectDeployments(h.ctx))
	prior, e := os.ReadFile(path)
	h.must(e)
	fence := func(ahead int64) {
		h.must(h.DB.Tx(h.ctx, func(tx *sql.Tx) error {
			c, e := store.Allocation(h.ctx, tx, false)
			if e != nil {
				return e
			}
			c.Restore = store.RestoreFence{Ahead: ahead}
			return c.Save(h.ctx, tx)
		}))
	}
	fence(1)
	h.loadDeploymentSetting("lab")
	h.must(h.collectDeployments(h.ctx))
	s, e := h.DeploymentStatus(h.ctx)
	h.must(e)
	if s.Blocked != "restore" || s.Scanned != 0 || h.deploymentCleanup.after.ID != 2 {
		t.Fatal(s)
	}
	fence(0)
	ctx, cancel := context.WithCancel(h.ctx)
	cancel()
	if h.collectDeployments(ctx) == nil {
		t.Fatal("cancelled scan succeeded")
	}
	current, e := os.ReadFile(path)
	h.must(e)
	if !bytes.Equal(prior, current) {
		t.Fatal("interrupted scan advanced progress")
	}
	h.must(h.collectDeployments(h.ctx))
	if h.deploymentCleanup.status.Scanned != 1 || h.deploymentCleanup.after != (DeploymentCursor{}) {
		t.Fatal("did not resume after hold")
	}
}
