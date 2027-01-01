//go:build dbtest

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
)

// Only explicit editor actions read versions. The transport must pass a
// missing or stale version through unchanged, just like a real client.
func (x *testSite) openEdit(token, kind string, body Row) Row {
	x.t.Helper()
	for _, item := range x.call(token, kind+"/list", Row{}, 0).list() {
		row := Row(item.(map[string]any))
		if row.I("id") != body.I("id") {
			continue
		}
		version, _ := row["editVersion"].(string)
		if version == "" || kind == "forward" && row.Has("outPort") {
			x.t.Fatal("invalid edit metadata", kind, body["id"])
		}
		before, changed := Row{}, Row{}
		form := Row{"id": body["id"], "expectedVersion": version, "original": before, "changes": changed}
		if body.Bool("preview") {
			form["preview"] = true
		}
		fields := body.Copy()
		if kind == "forward" {
			if row.I("status") >= -1 {
				form["expectedStatus"] = row["status"]
			}
			if body.Has("expectedStatus") {
				form["expectedStatus"] = body["expectedStatus"]
			}
			if !row.Has("targetHealth") && !row.Bool("targetHealthInvalid") {
				row["targetHealth"] = Row{"enabled": false}
			}
		}
		if kind == "forward-chain" {
			var h []route.Hop
			if json.Unmarshal([]byte(row.S("hopsJson")), &h) != nil {
				x.t.Fatal("invalid hops")
			}
			row["hops"] = h
			row["remoteAddr"] = strings.Join(route.Targets(Row{"remote_addr": row["remoteAddr"], "target_host": row["targetHost"], "target_port": row["targetPort"]}), ",")
		}
		row["interfaceName"] = row.S("interfaceName")
		for key, value := range fields {
			switch key {
			case "id", "userId", "preview", "expectedStatus", "requestId", "targetHost", "targetPort", "probePlan":
				continue
			}
			if !sameEditValue(row[key], value) {
				before[key] = row[key]
				changed[key] = value
			}
		}
		if kind == "forward" && len(changed) == 0 && row.I("status") == -1 {
			form["redeploy"] = true
		}
		return form
	}
	x.t.Fatal("missing edit target", kind, body["id"])
	return nil
}

func (x *testSite) previewEdit(token, kind string, body Row, code int64) answer {
	x.t.Helper()
	draft := x.openEdit(token, kind, body)
	draft["preview"] = true
	return x.call(token, kind+"/update", draft, code)
}

func (x *testSite) confirmEdit(token, kind string, form Row) Row {
	x.t.Helper()
	preview := form.Copy()
	preview["preview"] = true
	data := x.call(token, kind+"/update", preview, 0).row()
	impact := Row(data["impact"].(map[string]any))
	if impact.S("stamp") == "" || impact.S("version") == "" {
		x.t.Fatal("missing impact", kind, data)
	}
	sent := form.Copy()
	sent["impactStamp"] = impact.S("stamp")
	if data.S("stamp") != "" {
		sent["handoffStamp"] = data.S("stamp")
	}
	return sent
}

func (x *testSite) preparedEdit(token, kind string, body Row) Row {
	x.t.Helper()
	return x.confirmEdit(token, kind, x.openEdit(token, kind, body))
}

func TestEditGuards(t *testing.T) {
	x := site(t, "edit_guards")
	entry := x.node("entry", "192.0.2.10").I("id")
	exit := x.node("exit", "192.0.2.11").I("id")
	tid := x.tunnel("original", entry, 0)
	x.grant(tid)
	fid := x.rule(tid, "original", 15222)
	rule := Row{"id": fid, "name": "draft", "tunnelId": tid, "inPort": 15222, "remoteAddr": "203.0.113.9:7777"}
	chain := Row{"name": "original", "protocol": "tcp", "inNodeId": entry, "remoteAddr": "192.0.2.55:443", "hops": []route.Hop{{NodeIDs: []int64{exit}}}, "inPort": 15821}
	x.adminAPI("forward-chain/create", chain, 0)
	chain["id"] = x.int("SELECT id FROM forward_chain")
	chain["name"] = "draft"
	tunnel := Row{"id": tid, "name": "draft", "flow": 2, "trafficRatio": 1.2, "protocol": "tls", "tcpListenAddr": "[::]", "udpListenAddr": "[::]"}
	for _, s := range []struct {
		kind, table, token string
		body               Row
	}{
		{"forward", "forward", x.user, rule},
		{"forward-chain", "forward_chain", x.admin, chain},
		{"tunnel", "tunnel", x.admin, tunnel},
	} {
		t.Run(s.kind, func(t *testing.T) {
			path, id := s.kind+"/update", s.body.I("id")
			read := func() Row { return x.one("SELECT * FROM "+s.table+" WHERE id=?", id) }
			deny := func(token string, form Row, review bool) {
				t.Helper()
				before, n := read(), len(x.calls)
				res := x.call(token, path, form, 409)
				if review != res.row().Bool("reviewAgain") || (!review && res["data"] != nil) || len(x.calls) != n || !reflect.DeepEqual(read(), before) {
					t.Fatal("conflict changed state or retry policy", form, res)
				}
			}
			rejectVersion := func(token string, form Row) {
				t.Helper()
				preview := form.Copy()
				preview["preview"] = true
				deny(token, preview, false)
				deny(token, form, false)
			}
			if s.kind == "forward" {
				for _, status := range []int{0, -1, 1} {
					x.exec("UPDATE forward SET status=? WHERE id=?", status, id)
					rejectVersion(x.user, s.body)
					rejectVersion(x.admin, s.body)
				}
			}
			pending := x.preparedEdit(s.token, s.kind, s.body)
			// A version alone must never turn an old whole-form submission
			// into a valid edit. Verify actual values, scope and field masks.
			whole := s.body.Copy()
			whole["expectedVersion"] = pending["expectedVersion"]
			whole["impactStamp"] = pending["impactStamp"]
			rejectVersion(s.token, whole)
			previous := pending.Copy()
			previous["original"] = pending["original"].(Row).Copy()
			previous["original"].(Row)["name"] = "wrong baseline"
			rejectVersion(s.token, previous)
			hidden := pending.Copy()
			hidden["original"] = Row{"userId": 1}
			hidden["changes"] = Row{"userId": 99}
			x.call(s.token, path, hidden, -1)
			invalid := pending.Copy()
			invalid["original"] = Row{}
			x.call(s.token, path, invalid, -1)
			missing := pending.Copy()
			delete(missing, "expectedVersion")
			rejectVersion(s.token, missing)
			missing = pending.Copy()
			delete(missing, "impactStamp")
			deny(s.token, missing, true)
			for _, v := range []any{nil, "", 42, "stale"} {
				b := pending.Copy()
				b["expectedVersion"] = v
				rejectVersion(s.token, b)
				b = pending.Copy()
				b["impactStamp"] = v
				deny(s.token, b, true)
			}
			modified := pending.Copy()
			modified["changes"] = pending["changes"].(Row).Copy()
			modified["changes"].(Row)["name"] = "other"
			deny(s.token, modified, true)
			// Statistics and ordering are independent of both form and review.
			other := x.confirmEdit(x.admin, s.kind, modified)
			baseline := read()
			switch s.kind {
			case "forward":
				x.exec("UPDATE forward SET in_flow=in_flow+10,inx=5 WHERE id=?", id)
			case "forward-chain":
				x.exec("UPDATE forward_chain SET in_flow=in_flow+10,sort_order=5,last_probe_time=5 WHERE id=?", id)
			}
			x.adminAPI(path, other, 0)
			got := read()
			if got.S("name") != "other" || got.I("desired_rev") != baseline.I("desired_rev") || got.I("status") != baseline.I("status") || s.kind != "tunnel" && got.I("in_flow") != baseline.I("in_flow")+10 {
				t.Fatal("display-only edit", got)
			}
			rejectVersion(s.token, pending)
			fresh := x.preparedEdit(s.token, s.kind, s.body)
			x.call(s.token, path, fresh, 0)
			if read().S("name") != "draft" {
				t.Fatal("fresh save failed")
			}
		})
	}
	if x.int("SELECT COUNT(*) FROM forward_operation")+x.int("SELECT COUNT(*) FROM chain_cleanup")+x.int("SELECT COUNT(*) FROM tunnel_sync") != 0 {
		t.Fatal("unexpected deployment")
	}

	// Obtain a fresh impact preview from an old draft, as well as submitting
	// the original confirmation. Neither may revert the new target or price.
	for _, s := range []struct {
		kind, query, field string
		form               Row
		value              any
	}{
		{"forward-chain", "SELECT remote_addr AS v FROM forward_chain WHERE id=?", "remoteAddr", chain, "192.0.2.66:443"},
		{"tunnel", "SELECT traffic_ratio AS v FROM tunnel WHERE id=?", "trafficRatio", tunnel, 1.5},
	} {
		path := s.kind + "/update"
		draft := s.form.Copy()
		draft["name"] = "just-rename"
		stale := x.preparedEdit(x.admin, s.kind, draft)
		peer := s.form.Copy()
		peer[s.field] = s.value
		x.adminAPI(path, x.preparedEdit(x.admin, s.kind, peer), 0)
		want := x.one(s.query, peer.I("id")).S("v")
		if want != peer.S(s.field) {
			t.Fatal("peer change missing", want, peer)
		}
		n := len(x.calls)
		x.adminAPI(path, stale, 409)
		delete(stale, "impactStamp")
		stale["preview"] = true
		x.adminAPI(path, stale, 409)
		if len(x.calls) != n || x.one(s.query, peer.I("id")).S("v") != want {
			t.Fatal("stale form overwrote", s.kind)
		}
	}

	// A newly affected rule changes only the impact, not the tunnel settings.
	tunnel["trafficRatio"] = 1.8
	confirmed := x.preparedEdit(x.admin, "tunnel", tunnel)
	x.rule(tid, "added", 16113)
	if !x.adminAPI("tunnel/update", confirmed, 409).row().Bool("reviewAgain") {
		t.Fatal("changed scope requires a new confirmation")
	}
	if x.int("SELECT traffic_ratio*10 DIV 1 FROM tunnel WHERE id=?", tid) != 15 {
		t.Fatal("price changed before confirmation")
	}
	reviewed := x.confirmEdit(x.admin, "tunnel", x.openEdit(x.admin, "tunnel", tunnel))
	if reviewed.S("expectedVersion") != confirmed.S("expectedVersion") || reviewed.S("impactStamp") == confirmed.S("impactStamp") {
		t.Fatal("version and impact conflated")
	}
	x.adminAPI("tunnel/update", reviewed, 0)
}

func TestReviewedPartialFields(t *testing.T) {
	x := site(t, "review_fields")
	entry := x.node("entry", "192.0.2.40").I("id")
	tid := x.tunnel("managed", entry, 0)
	x.grant(tid)
	x.member("forward/create", Row{"name": "old", "tunnelId": tid, "remoteAddr": "192.0.2.99:443,192.0.2.100:8443",
		"strategy": "round", "inPort": 17010, "probeMode": "udp_echo", "udpEchoPort": 18080,
		"targetHealth": Row{"enabled": true, "tcp": true, "udpMode": "off", "intervalSeconds": 60, "timeoutSeconds": 2}}, 0)
	before := x.one("SELECT * FROM forward")
	id := before.I("id")
	x.calls = nil
	rename := x.preparedEdit(x.user, "forward", Row{"id": id, "name": "new"})
	if len(rename["changes"].(Row)) != 1 || rename["original"].(Row).S("name") != "old" {
		t.Fatal(rename)
	}
	x.member("forward/update", rename, 0)
	after := x.one("SELECT * FROM forward")
	if after.S("name") != "new" || !sameRule(before, after) || len(x.calls) > 0 {
		t.Fatal("rename changed probes, targets, port or service")
	}
	change := x.preparedEdit(x.user, "forward", Row{"id": id, "targetHealth": Row{"enabled": false}, "udpEchoPort": 19302, "inPort": nil})
	x.member("forward/update", change, 0)
	after = x.one("SELECT * FROM forward")
	if after.S("target_health_config") != "" || after.I("udp_echo_port") != 19302 || after.I("in_port") != 17010 || after.S("probe_mode") != "udp_echo" {
		t.Fatal("explicit clears not applied")
	}
	update := x.preparedEdit(x.admin, "tunnel", Row{"id": tid, "name": "renamed"})
	x.adminAPI("tunnel/update", update, 0)
	if x.int("SELECT flow FROM tunnel") != 2 || x.int("SELECT traffic_ratio*10 DIV 1 FROM tunnel") != 12 || x.int("SELECT COUNT(*) FROM tunnel_sync") != 0 {
		t.Fatal("unrelated pricing or listener work")
	}
}

func TestPendingListenerEdit(t *testing.T) {
	x := site(t, "pending_listener_edit")
	id := x.node("edge", "192.0.2.44").I("id")
	tid := x.tunnel("direct", id, 0)
	x.grant(tid)
	fid := x.rule(tid, "online", 15200)
	calls := 0
	x.refresh = func(_ context.Context, rule int64, gen string) error {
		calls++
		if rule != fid || gen == "" {
			t.Fatal("wrong listener target")
		}
		return errors.New("offline")
	}
	edit := func(change Row, code int64) Row {
		change["id"] = tid
		return x.adminAPI("tunnel/update", x.preparedEdit(x.admin, "tunnel", change), code).row()
	}
	original := edit(Row{"udpListenAddr": "[::]"}, 1)
	if calls != 1 || original.S("generation") == "" {
		t.Fatal("expected one pending listener")
	}
	after := edit(Row{"name": "renamed"}, 1)
	if calls != 1 || after.S("generation") != original.S("generation") || x.int("SELECT COUNT(*) FROM tunnel_sync WHERE forward_id=?", fid) != 1 {
		t.Fatalf("rename retried or replaced listener sync; total calls %d", calls)
	}
	x.refresh = func(_ context.Context, rule int64, gen string) error {
		if rule != fid || gen != original.S("generation") {
			t.Fatal("wrong explicit retry")
		}
		calls++
		return nil
	}
	x.adminAPI("tunnel/retry-listeners", Row{"id": tid, "generation": original["generation"]}, 0)
	if calls != 2 || x.int("SELECT COUNT(*) FROM tunnel_sync WHERE forward_id=?", fid) != 0 {
		t.Fatal("explicit retry")
	}
}
