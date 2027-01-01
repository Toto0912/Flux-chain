//go:build dbtest

package httpapi

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
)

// Real rows imported from v1 can contain two textual representations of one
// address. A rename must neither normalize the stored form nor touch listeners.
func TestLegacyChainEdits(t *testing.T) {
	x := site(t, "legacy_chain")
	a := x.node("old-ingress", "192.0.2.4").I("id")
	b := x.node("old-exit", "192.0.2.5").I("id")
	const alias = "[::ffff:192.0.2.41]:7070"
	form := Row{"name": "legacy", "inNodeId": a, "inPort": 21002, "protocol": "tcp", "hops": []route.Hop{{NodeIDs: []int64{b}}}, "remoteAddr": alias}
	x.adminAPI("forward-chain/create", form, 0)
	id := x.int("SELECT id FROM forward_chain")
	form["id"] = id
	x.exec("UPDATE forward_chain SET remote_addr=?,strategy='round',paths_json=JSON_SET(paths_json,'$[0].activeTarget',?,'$[0].pathPending',true) WHERE id=?", alias+",192.0.2.41:07070", alias, id)
	row := func() Row { return x.one("SELECT * FROM forward_chain WHERE id=?", id) }
	before := row()
	form["name"] = "renamed"
	x.calls = nil
	x.adminAPI("forward-chain/update", x.preparedEdit(x.admin, "forward-chain", form), 0)
	after := row()
	if after.I("updated_time") <= before.I("updated_time") {
		t.Fatal("rename must invalidate an earlier edit preview")
	}
	before["name"], before["updated_time"] = "renamed", after["updated_time"]
	if !reflect.DeepEqual(after, before) || len(x.calls) > 0 {
		t.Fatal("renaming a legacy row changed its targets, path or listeners", x.calls)
	}
	x.exec("INSERT INTO chain_cleanup(chain_id,kind,resources) VALUES(?,'edit','[]')", id)
	form["name"] = "blocked-rename"
	x.previewEdit(x.admin, "forward-chain", form, 409)
	if !reflect.DeepEqual(row(), before) || len(x.calls) > 0 {
		t.Fatal("pending operation was overwritten")
	}
	x.exec("DELETE FROM chain_cleanup WHERE chain_id=?", id)
	form["strategy"] = "round"
	for _, targets := range []string{alias + ",192.0.2.42:7070", "192.0.2.42:7070," + alias, "backend.example.:443,other.example.:443"} {
		form["remoteAddr"] = targets
		x.calls = nil
		x.adminAPI("forward-chain/update", x.preparedEdit(x.admin, "forward-chain", form), 0)
		if row().S("remote_addr") != targets || !slices.Contains(x.calls, "AddService") || !slices.Contains(x.calls, "DeleteService") {
			t.Fatal("target order edit", targets, x.calls)
		}
	}
	delete(form, "remoteAddr")
	delete(form, "strategy")
	form["targetHost"], form["targetPort"] = "backend.example.", 443
	x.calls = nil
	before = row()
	legacy := x.openEdit(x.admin, "forward-chain", form)
	legacy["original"].(Row)["targetHost"] = before.S("target_host")
	legacy["changes"].(Row)["targetHost"] = form["targetHost"]
	legacy["preview"] = true
	x.adminAPI("forward-chain/update", legacy, -1)
	if len(x.calls) > 0 || !reflect.DeepEqual(row(), before) || x.int("SELECT count(*) FROM chain_cleanup") != 0 {
		t.Fatal("legacy form truncated multiple targets")
	}
	form["remoteAddr"] = "backend.example.:443"
	var deployed []string
	send := x.rpc
	x.rpc = func(ctx context.Context, n int64, s, m string, in, out any) error {
		if m == "AddService" {
			deployed = append(deployed, route.Encode(in))
		}
		return send(ctx, n, s, m, in, out)
	}
	x.adminAPI("forward-chain/update", x.preparedEdit(x.admin, "forward-chain", form), 0)
	if !strings.Contains(strings.Join(deployed, "\n"), "backend.example.:443") {
		t.Fatal("absolute DNS name lost on deployment")
	}
	delete(form, "remoteAddr")
	form["name"] = "absolute"
	x.calls = nil
	x.adminAPI("forward-chain/update", x.preparedEdit(x.admin, "forward-chain", form), 0)
	if row().S("remote_addr") != "backend.example.:443" || len(x.calls) > 0 {
		t.Fatal("single target rename")
	}
	x.online[b] = false
	x.adminAPI("forward-chain/delete", Row{"id": id}, 202)
	if row().I("id") != id || x.int("SELECT COUNT(*) FROM chain_cleanup WHERE chain_id=? AND kind='delete'", id) != 1 {
		t.Fatal("forgot offline exit")
	}
	x.adminAPI("node/delete", Row{"id": b}, -1)
	x.online[b] = true
	if err := x.reconcileChain(x.ctx, id); err != nil || x.int("SELECT count(*) FROM chain_cleanup") != 0 || x.int("SELECT count(*) FROM forward_chain") != 0 {
		t.Fatal("reconnection did not finish deletion", err)
	}
}
func TestLegacyForwardEdits(t *testing.T) {
	x := site(t, "legacy_forward")
	a := x.node("ingress", "192.0.2.4").I("id")
	b := x.node("exit", "192.0.2.5")
	id := b.I("id")
	tid, local := x.tunnel("dual", a, id), x.tunnel("local", a, 0)
	x.grant(tid)
	x.grant(local)
	f := Row{"tunnelId": tid, "name": "ordinary", "inPort": 19555, "remoteAddr": "localhost:80"}
	x.member("forward/create", f, -1)
	if x.int("SELECT COUNT(*) FROM forward") != 0 {
		t.Fatal("member used local service")
	}
	f["remoteAddr"] = "backend.example:80"
	x.member("forward/create", f, 0)
	fid := x.int("SELECT id FROM forward")
	f["id"] = fid
	x.exec("UPDATE forward SET in_flow=17 WHERE id=?", fid)
	x.calls = nil
	x.adminAPI("node/update", editOne(id, "serverIp", b.S("serverIp"), "192.0.2.12"), -1)
	if x.one("SELECT out_ip FROM tunnel WHERE id=?", tid).S("out_ip") != b.S("serverIp") || len(x.calls) != 0 {
		t.Fatal("active tunnel's address changed")
	}
	x.online[id] = false
	x.adminAPI("node/update", Row{"id": id, "original": Row{"name": b.S("name"), "http": 0}, "changes": Row{"name": "new-exit", "http": 1}}, -1)
	x.adminAPI("node/update", editOne(id, "name", b.S("name"), "new-exit"), 0)
	if x.one("SELECT name FROM node WHERE id=?", id).S("name") != "new-exit" || len(x.calls) > 0 {
		t.Fatal("offline node rename")
	}
	x.online[id] = true
	f["tunnelId"] = local
	x.member("forward/update", x.reviewed(f), 0)
	if x.int("SELECT count(*) FROM forward WHERE out_port IS NULL AND tunnel_id=? AND in_flow=17", local) != 1 {
		t.Fatal("stale exit after migration")
	}
	x.exec("UPDATE forward SET status=-1 WHERE id=?", fid)
	f["remoteAddr"] = "backend.example:00080"
	x.calls = nil
	x.member("forward/update", x.preparedEdit(x.user, "forward", f), 0)
	if !slices.Contains(x.calls, "AddService") || x.int("SELECT COUNT(*) FROM forward WHERE remote_addr='backend.example:80' AND status=1 AND in_flow=17") != 1 {
		t.Fatal("error state repair or port normalization", x.calls)
	}
}
