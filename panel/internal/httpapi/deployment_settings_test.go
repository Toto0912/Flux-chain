//go:build dbtest

package httpapi

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
)

func TestDeploymentHistoryAdmin(t *testing.T) {
	const status = "config/deployments/status"
	const preview = "config/deployments/preview"
	const update = "config/deployments/update"
	h := historyFixture(site(t, "deployment_web"), false)
	h.setupCleanup(t)
	state := func() Row { return h.adminAPI(status, nil, 0).row() }
	verify := func(on bool) string {
		t.Helper()
		s := state()
		if !s.Has("enabled") || s.Bool("enabled") != on || s.S("revision") == "" || s.I("keep") != 8 || s.I("intervalMinutes") != 10 || s.I("batchSize") != 32 {
			t.Fatalf("wrong state %+v", s)
		}
		return s.S("revision")
	}
	request := func(rev string, enable bool) Row {
		return Row{"expectedRevision": rev, "enabled": enable}
	}

	first := verify(false)
	for _, path := range []string{status, preview, update} {
		h.call("", path, request(first, true), 401)
		h.member(path, request(first, true), 403)
	}
	for _, body := range []Row{nil, {"enabled": true}, {"expectedRevision": first}, {"enabled": "false", "expectedRevision": first},
		{"enabled": true, "expectedRevision": first, "delete": true}} {
		h.adminAPI(update, body, -1)
	}
	h.adminAPI("config/update", siteEdit(h.adminAPI("config/list", nil, 0).row(), Row{"deploymentCleanup": "true"}), -1)
	h.adminAPI(preview, Row{"after": Row{"kind": "chain", "id": 1}}, -1)
	h.deploy("create")
	for i := 0; i < 11; i++ {
		h.edit()
	}
	out := h.adminAPI(preview, Row{}, 0).row()
	scan := Row(out["scan"].(map[string]any))
	counts := Row(out["counts"].(map[string]any))
	if scan.I("scanned") != 12 || scan.I("eligible") != 3 || scan.I("eligibleNodes") != 3 || scan.I("eligibleCommands") != 3 ||
		counts.I("operations") != 12 || counts.I("nodes") != 12 || counts.I("commands") != 12 || h.int("SELECT COUNT(*) FROM engine_operation") != 12 {
		t.Fatal("unexpected preview", out)
	}
	if _, e := os.Stat(h.deploymentFile()); !os.IsNotExist(e) || verify(false) != first {
		t.Fatal("inspection or invalid input wrote settings")
	}

	// Writer verification is required even behind the admin route.
	writer := h.CheckLock
	h.CheckLock = func(context.Context) error { return errors.New("lost lock") }
	h.adminAPI(status, nil, 503)
	h.adminAPI(preview, Row{}, 503)
	h.adminAPI(update, request(first, true), 503)
	h.CheckLock = writer
	if verify(false) != first {
		t.Fatal("lock failure changed state")
	}

	h.adminAPI(update, request(first, true), 0)
	second := verify(true)
	if first == second || h.int("SELECT COUNT(*) FROM engine_operation") != 12 {
		t.Fatal("enable must not run a sweep")
	}
	content, e := os.ReadFile(h.deploymentFile())
	h.must(e)
	h.adminAPI("config/update", siteEdit(h.adminAPI("config/list", nil, 0).row(), Row{"app_name": "Independent"}), 0)
	after, e := os.ReadFile(h.deploymentFile())
	h.must(e)
	if !bytes.Equal(content, after) || verify(true) != second {
		t.Fatal("basic settings rewrote deployment settings")
	}
	h.adminAPI(update, request(first, false), 409)
	h.must(h.SetDeploymentCleanup(h.ctx, false))
	h.adminAPI(update, request(first, true), 409)
	h.loadDeploymentSetting("lab")
	h.adminAPI(update, request(second, true), 409)
	third := verify(false)
	h.adminAPI(update, request(third, true), 0)
	h.must(h.collectDeployments(h.ctx))
	if s := state(); s.I("lastScanned") != 12 || s.I("lastReclaimed") != 3 || s.I("lastFailures") != 0 {
		t.Fatal(s)
	}
	h.adminAPI(update, request(verify(true), false), 0)
	h.loadDeploymentSetting("lab")
	verify(false)
	h.preview(0)
	h.must(os.WriteFile(h.deploymentFile(), []byte("invalid"), 0600))
	h.loadDeploymentSetting("lab")
	if s := state(); s.S("blocked") != "setting" || s.Bool("enabled") {
		t.Fatal(s)
	}
	h.adminAPI(update, request(verify(false), true), 409)
	h.adminAPI(update, request(verify(false), false), 0)
	if state().S("blocked") != "" {
		t.Fatal("explicit pause did not repair disabled setting")
	}

	// A full first page must advance over the protected entries, too.
	for i := 0; i < 24; i++ {
		h.edit()
	}
	part := h.adminAPI(preview, Row{}, 0).row()
	page := Row(part["scan"].(map[string]any))
	rest := h.adminAPI(preview, Row{"after": page["next"]}, 0).row()
	tail := Row(rest["scan"].(map[string]any))
	if page.I("scanned") != 32 || page.I("eligible") != 24 || tail.I("scanned") != 1 || tail.I("eligible") != 0 || tail.Has("next") || rest.Has("counts") ||
		h.int("SELECT COUNT(*) FROM engine_operation") != 33 {
		t.Fatal("preview pagination", part, rest)
	}
}
