//go:build dbtest

package httpapi

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type testSite struct {
	*App
	t           *testing.T
	ctx         context.Context
	admin, user string
	uid         int64
	calls       []string
	online      map[int64]bool
}

func site(t *testing.T, label string) *testSite {
	t.Helper()
	cfg, e := settings.Load()
	if e != nil {
		t.Fatal(e)
	}
	if os.Getenv("FC_DISPOSABLE_DB") != "1" || cfg.Name != "fc2_test_http" {
		t.Fatal("use an isolated, disposable MySQL database")
	}
	cfg.Name += "_" + label
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	t.Cleanup(cancel)
	db, e := store.Open(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	if n, err := store.Scalar(ctx, db, "SELECT COUNT(*) FROM authority_counter"); err != nil {
		t.Fatal(err)
	} else if n == 0 {
		if err = db.Tx(ctx, func(tx *sql.Tx) error { return store.InitializeAllocator(ctx, tx, "lab") }); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { db.Close() })
	a, e := New(db, cfg)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(a.Close)
	// Deterministic background-task scheduling. HTTP requests still traverse the
	// complete public router and authenticate against the real test database.
	a.ready.Store(true)
	a.readyKeys = func(context.Context, int64, string, ...string) error { return nil }
	x := &testSite{a, t, ctx, "", "", 0, nil, map[int64]bool{}}
	a.info = func(id int64) (session.Info, bool) {
		return session.Info{Session: wire.Session{NodeID: id, ID: fmt.Sprintf("simulated-%d", id)}, Active: x.online[id], Hello: wire.Hello{Features: wire.Features()}}, x.online[id]
	}
	a.rpc = func(ctx context.Context, node int64, sid, method string, in, out any) error {
		x.calls = append(x.calls, method)
		if !x.online[node] {
			return errors.New("simulated offline")
		}
		switch method {
		case "SetProtocol":
			q := in.(wire.ProtocolPatch)
			return wire.Convert(wire.ProtocolAck{State: nft.ProtocolState{Mask: *q.HTTP | *q.TLS<<1 | *q.SOCKS<<2, Status: "applied", Revision: 3}}, out)
		case "NftUpdateRuntimeConfig":
			q := in.(nft.RuntimeConfig)
			return wire.Convert(nft.RuntimeAck{Persisted: true, NodeID: node, SessionID: sid, ConfigSeq: q.ConfigSeq, Success: true, DNSRefreshSeconds: *q.DNSRefreshSeconds}, out)
		case "TcpPing":
			return wire.Convert(wire.TcpPingResponse{AverageTime: 10, Success: true}, out)
		}
		return nil
	}
	x.exec("UPDATE user SET user='owner',pwd=? WHERE role_id=0", auth.Hash("passwd1"))
	x.admin = x.call("", "user/login", Row{"username": "owner", "password": "passwd1"}, 0).row().S("token")
	x.adminAPI("user/create", x.userBody(), 0)
	x.uid = x.int("SELECT id FROM user WHERE user='member'")
	x.user = x.call("", "user/login", Row{"username": "member", "password": "passwd2"}, 0).row().S("token")
	if x.admin == "" || x.user == "" {
		t.Fatal("login")
	}
	return x
}
func (x *testSite) userBody() Row {
	return Row{"user": "member", "pwd": "passwd2", "flow": 10, "num": 8, "expTime": millis() + 2*billing.Day, "flowResetTime": 31, "status": 1}
}
func (x *testSite) exec(q string, args ...any) int64 {
	x.t.Helper()
	res, e := x.DB.ExecContext(x.ctx, q, args...)
	if e != nil {
		x.t.Fatal(e)
	}
	id, _ := res.LastInsertId()
	return id
}
func (x *testSite) int(q string, args ...any) int64 {
	x.t.Helper()
	n, e := store.Scalar(x.ctx, x.DB, q, args...)
	if e != nil {
		x.t.Fatal(e)
	}
	return n
}
func (x *testSite) mustRows(q string) []Row {
	x.t.Helper()
	rows, e := store.Rows(x.ctx, x.DB, q)
	if e != nil {
		x.t.Fatal(e)
	}
	return rows
}
func (x *testSite) one(q string, args ...any) Row {
	x.t.Helper()
	r, e := store.One(x.ctx, x.DB, q, args...)
	if e != nil {
		x.t.Fatal(e)
	}
	return r
}

type answer Row

func (v answer) row() Row    { r, _ := v["data"].(map[string]any); return Row(r) }
func (v answer) list() []any { r, _ := v["data"].([]any); return r }
func (x *testSite) adminAPI(path string, b Row, code int64) answer {
	x.t.Helper()
	return x.call(x.admin, path, b, code)
}
func (x *testSite) member(path string, b Row, code int64) answer {
	x.t.Helper()
	return x.call(x.user, path, b, code)
}
func (x *testSite) call(token, path string, b any, code int64) answer {
	x.t.Helper()
	if in, ok := b.(Row); ok && (path == "forward/create" || path == "forward-chain/create") && !in.Has("requestId") {
		v := in.Copy()
		v["requestId"] = wire.ID()
		b = v
	}
	buf, _ := json.Marshal(b)
	req := httptest.NewRequest("POST", "/api/v1/"+path, bytes.NewReader(buf))
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	w := httptest.NewRecorder()
	x.App.ServeHTTP(w, req)
	var out Row
	if w.Code != 200 || wire.Decode(w.Body.Bytes(), &out) != nil || !out.Has("code") || out.I("code") != code {
		x.t.Fatalf("%s expected %d, received %d %s", path, code, w.Code, w.Body.String())
	}
	return answer(out)
}
func (x *testSite) node(name, ip string) Row {
	b := Row{"name": name, "ip": ip, "serverIp": ip, "portSta": 11000, "portEnd": 32000}
	x.adminAPI("node/create", b, 0)
	id := x.int("SELECT id FROM node WHERE name=?", name)
	b["id"] = id
	x.online[id] = true
	i, _ := x.info(id)
	if !x.recordCapability(i, nft.CapabilityReport{NodeID: id, SessionID: i.ID, State: "READY", LocalAddresses: []string{ip, "192.0.2.77"}, ProtocolState: nft.ProtocolState{Status: "applied"}}) {
		x.t.Fatal("simulated address")
	}
	return b
}
func (x *testSite) tunnel(name string, entry, exit int64) int64 {
	k := 1
	if exit != 0 {
		k = 2
	}
	x.adminAPI("tunnel/create", Row{"type": k, "name": name, "inNodeId": entry, "outNodeId": exit, "flow": 2, "trafficRatio": 1.2, "protocol": "tls"}, 0)
	return x.int("SELECT id FROM tunnel WHERE name=?", name)
}
func (x *testSite) grant(tid int64) Row {
	r := x.userBody()
	r["tunnelId"] = tid
	r["userId"] = x.uid
	x.adminAPI("tunnel/user/assign", r, 0)
	r["id"] = x.int("SELECT id FROM user_tunnel WHERE user_id=? AND tunnel_id=?", x.uid, tid)
	return r
}
func (x *testSite) rule(tid int64, name string, port int) int64 {
	return x.exec("INSERT INTO forward (created_time,updated_time,user_id,user_name,name,tunnel_id,in_port,remote_addr,status) VALUES(1,1,?,'member',?,?,?,'203.0.113.9:7777',1)", x.uid, name, tid, port)
}
func TestManagement(t *testing.T) {
	x := site(t, "management")
	for _, h := range strings.Fields("user/create user/list user/delete user/update user/reset node/create node/list node/update node/delete node/install node/nft/impact node/nft/verify tunnel/create tunnel/list tunnel/retry-listeners tunnel/update tunnel/delete tunnel/user/assign tunnel/user/remove tunnel/user/list tunnel/user/update tunnel/user/retry-speed tunnel/diagnose config/update config/update-single config/list speed-limit/create speed-limit/list speed-limit/update speed-limit/delete speed-limit/tunnels telegram/admin/config telegram/admin/config/update telegram/admin/test") {
		x.member(h, Row{"id": 1}, 403)
	}
	if len(x.calls) != 0 {
		t.Fatal("unauthorized RPC")
	}
	x.adminAPI("user/update", editOne(x.uid, "num", 8, 9), 0)
	x.adminAPI("user/delete", Row{"id": 1}, -1)
	if users := x.adminAPI("user/list", nil, 0).list(); len(users) != 1 || strings.Contains(fmt.Sprint(users), "pwd") {
		t.Fatal("user list")
	}
	x.adminAPI("config/update", siteEdit(x.adminAPI("config/list", nil, 0).row(), Row{"ip": "HTTPS://[2001:db8::1]:6366/p/q'v/", "app_name": "demo", dnsInterval: "30", "captcha_type": "CONCAT", "captcha_enabled": "false"}), 0)
	x.adminAPI("config/update", siteEdit(x.adminAPI("config/list", nil, 0).row(), Row{"app_name": "modified", dnsInterval: "029"}), -1)
	x.adminAPI("config/update-single", siteEdit(Row{dnsInterval: "30"}, Row{dnsInterval: ""}), 0)
	cfg := x.adminAPI("config/list", nil, 0).row()
	if cfg.S("app_name") != "demo" || cfg.S(dnsInterval) != "" || x.interval(x.ctx) != 300 {
		t.Fatal("config atomicity")
	}
	x.member("config/get", Row{"name": "ip"}, 403)
	a, b := x.node("entry", "192.0.2.1"), x.node("exit", "192.0.2.2")
	aid, bid := a.I("id"), b.I("id")
	commands := x.adminAPI("node/install", Row{"id": aid, "includeOffline": true}, 0).row()
	if !strings.Contains(commands.S("online"), "/v2.0.0/") || !strings.Contains(commands.S("offline"), `[2001:db8::1]:6366/p/q'"'"'v`) {
		t.Fatal("commands")
	}
	x.adminAPI("node/update", editOne(aid, "http", 0, 1), 0)
	x.adminAPI("node/update", editOne(aid, "http", 1, nil), -1)
	x.adminAPI("node/update", editOne(bid, "nftLocalIp", "", "192.0.2.77"), -1)
	x.adminAPI("node/update", editOne(bid, "nftExitIp", "", " 192.0.2.77 "), 0)
	x.adminAPI("node/update", editOne(bid, "name", "exit", "exit-renamed"), 0)
	x.adminAPI("node/update", editOne(bid, "nftExitIp", "192.0.2.77", nil), -1)
	if x.one("SELECT nft_exit_ip FROM node WHERE id=?", bid).S("nft_exit_ip") != "192.0.2.77" {
		t.Fatal("omission or invalid input cleared exit")
	}
	f := x.exec(`INSERT INTO forward_chain(created_time,updated_time,in_port,in_node_id,name,target_host,target_port,hops_json,paths_json,endpoint_ports_json,chain_engine) VALUES(1,1,11000,?,'chain','203.0.113.1',8888,?,'[]','{}','nftables')`, aid, fmt.Sprintf(`[{"nodeIds":[9999,%d]}]`, bid))
	clear := editOne(bid, "nftExitIp", "192.0.2.77", "")
	x.adminAPI("node/update", clear, -1)
	x.exec("UPDATE forward_chain SET status=0 WHERE id=?", f)
	for _, node := range []int64{aid, bid} {
		impact := x.adminAPI("node/nft/impact", Row{"id": node}, 0).row()
		if !sameEditValue(impact["rules"], []Row{{"kind": "chain", "id": f, "name": "chain", "status": 0}}) {
			t.Fatal("missing chain in node impact", impact)
		}
	}
	x.adminAPI("node/update", clear, 0)
	if x.int("SELECT COUNT(*) FROM node WHERE id=? AND nft_exit_ip IS NULL", bid) != 1 {
		t.Fatal("clear failed")
	}
	x.exec("DELETE FROM forward_chain WHERE id=?", f)
	old := x.one("SELECT secret FROM node WHERE id=?", bid).S("secret")
	x.adminAPI("node/update", Row{"id": bid, "rotateSecret": true}, 0)
	if x.int("SELECT COUNT(*) FROM node WHERE id=? AND secret=?", bid, old) != 0 {
		t.Fatal("secret unchanged")
	}
	if strings.Contains(fmt.Sprint(x.adminAPI("node/list", nil, 0)), old) {
		t.Fatal("secret leaked")
	}
	tid := x.tunnel("direct", aid, 0)
	dual := x.tunnel("dual", aid, bid)
	if len(x.adminAPI("tunnel/list", nil, 0).list()) != 2 || len(x.member("tunnel/user/tunnel", nil, 0).list()) != 0 {
		t.Fatal("visibility")
	}
	if len(x.adminAPI("tunnel/diagnose", Row{"tunnelId": dual}, 0).row()["results"].([]any)) != 2 {
		t.Fatal("diagnose")
	}
	g := x.grant(tid)
	d := x.grant(dual)
	if len(x.adminAPI("tunnel/user/list", Row{"userId": x.uid}, 0).list()) != 2 || len(x.member("tunnel/user/tunnel", nil, 0).list()) != 2 {
		t.Fatal("grants")
	}
	if len(x.member("user/package", nil, 0).row()["statisticsFlows"].([]any)) != 24 {
		t.Fatal("history")
	}
	fid := x.rule(tid, "normal", 13000)
	bid2 := x.rule(tid, "second", 13001)
	x.rule(dual, "secure", 13002)
	x.adminAPI("node/update", editOne(aid, "portSta", 11000, 14000), -1)
	speed := Row{"tunnelId": tid, "name": "small", "tunnelName": "direct", "speed": 9, "requestId": "limit-test"}
	for _, field := range []string{"speed", "tunnelName", "tunnelId"} {
		rejected := speed.Copy()
		rejected[field] = Row{"speed": int64(2147483648), "tunnelName": "old", "tunnelId": 0}[field]
		result := x.adminAPI("speed-limit/create", rejected, -1).row()
		if result.S("createState") != "rejected" || result.S("requestId") != "limit-test" ||
			result.Bool("refreshTunnels") != (field != "speed") ||
			x.int("SELECT COUNT(*) FROM operation_request WHERE kind='limit'") != 0 || x.int("SELECT COUNT(*) FROM speed_limit") != 0 {
			t.Fatalf("ambiguous rejection for %s: %v", field, result)
		}
	}
	x.adminAPI("speed-limit/create", speed, 0)
	x.adminAPI("speed-limit/create", speed, 0)
	conflict := speed.Copy()
	conflict["speed"] = 10
	if x.adminAPI("speed-limit/create", conflict, -1).row().S("createState") != "" ||
		x.int("SELECT COUNT(*) FROM operation_request WHERE kind='limit'") != 1 || x.int("SELECT COUNT(*) FROM speed_limit") != 1 {
		t.Fatal("a committed request must remain identifiable on retry or digest conflict")
	}
	delete(speed, "requestId")
	speed["id"] = x.int("SELECT id FROM speed_limit WHERE name='small'")
	speed["speed"] = 10
	x.adminAPI("speed-limit/update", rateEdit(speed.I("id"), tid, 9, 10), 0)
	if len(x.adminAPI("speed-limit/list", nil, 0).list()) != 1 || len(x.adminAPI("speed-limit/tunnels", nil, 0).list()) != 2 {
		t.Fatal("limits")
	}
	invoked := []int64{}
	x.refresh = func(_ context.Context, id int64, gen string) error {
		invoked = append(invoked, id)
		if id == fid || gen != "speed" {
			return errors.New("offline")
		}
		return nil
	}
	resp := x.adminAPI("tunnel/user/update", grantEdit(x.uid, g.I("id"), "speedId", nil, speed["id"]), 1).row()
	if fmt.Sprint(resp["pending"]) != fmt.Sprint([]int64{fid}) || fmt.Sprint(resp["synced"]) != fmt.Sprint([]int64{bid2}) {
		t.Fatal(resp)
	}
	x.adminAPI("speed-limit/delete", speed, -1)
	invoked = nil
	x.refresh = func(_ context.Context, id int64, gen string) error {
		invoked = append(invoked, id)
		if gen != "speed" {
			return errors.New("offline")
		}
		return nil
	}
	x.adminAPI("tunnel/user/retry-speed", Row{"expectedUserId": x.uid, "id": g.I("id"), "ruleIds": []int64{fid, fid, 99999}}, 0)
	if len(invoked) != 1 || invoked[0] != fid {
		t.Fatal("selective retry", invoked)
	}
	x.adminAPI("tunnel/user/update", grantEdit(x.uid, g.I("id"), "speedId", speed["id"], nil), 0)
	if x.int("SELECT COUNT(*) FROM user_tunnel WHERE speed_id IS NOT NULL") != 0 {
		t.Fatal("limit not cleared")
	}
	x.adminAPI("speed-limit/delete", speed, 0)
	listener := Row{"id": tid, "name": "direct", "flow": 1, "tcpListenAddr": "[::]", "udpListenAddr": "[::]"}
	gen := x.adminAPI("tunnel/update", x.preparedEdit(x.admin, "tunnel", listener), 1).row().S("generation")
	listener["udpListenAddr"] = "0.0.0.0"
	newer := x.adminAPI("tunnel/update", x.preparedEdit(x.admin, "tunnel", listener), 1).row().S("generation")
	x.adminAPI("tunnel/retry-listeners", Row{"id": tid, "generation": gen}, 409)
	x.refresh = func(_ context.Context, id int64, g string) error {
		if g != newer {
			t.Fatal("stale listener")
		}
		return nil
	}
	x.adminAPI("tunnel/retry-listeners", Row{"id": tid, "generation": newer}, 0)
	x.exec("UPDATE forward SET forward_engine='nftables',nft_target_family=6,remote_addr='game.test:5000' WHERE id=?", fid)
	listener["tcpListenAddr"] = "0.0.0.0"
	x.previewEdit(x.admin, "tunnel", listener, -1)
	x.exec("UPDATE user_tunnel SET in_flow=4,out_flow=5 WHERE id=?", d.I("id"))
	x.adminAPI("user/reset", Row{"expectedUserId": x.uid, "id": d.I("id"), "type": 2}, 0)
	if x.int("SELECT in_flow+out_flow FROM user_tunnel WHERE id=?", d.I("id")) != 0 {
		t.Fatal("reset")
	}
	x.adminAPI("tunnel/user/remove", Row{"id": d.I("id"), "expectedUserId": x.uid}, 0)
	if x.int("SELECT remaining FROM forward_operation WHERE rule_name='secure'") != 15 {
		t.Fatal("two-ended cleanup")
	}
	x.adminAPI("user/delete", Row{"id": x.uid}, 0)
	if x.int("SELECT COUNT(*) FROM forward_operation WHERE remaining>0") != 3 || x.int("SELECT COUNT(*) FROM forward") != 0 {
		t.Fatal("detached cleanup")
	}
	x.member("user/package", nil, 401)
	x.adminAPI("tunnel/delete", Row{"id": dual}, -1)
	for _, r := range x.mustRows("SELECT forward_id FROM forward_operation") {
		if e := x.processForward(x.ctx, r.I("forward_id")); e != nil {
			t.Fatal(e)
		}
	}
	if x.int("SELECT COUNT(*) FROM node_port_reservation") != 0 || x.int("SELECT COUNT(*) FROM forward_operation") != 0 {
		t.Fatal("cleanup not settled")
	}
	for _, id := range []int64{dual, tid} {
		x.adminAPI("tunnel/delete", Row{"id": id}, 0)
	}
	for _, id := range []int64{aid, bid} {
		x.adminAPI("node/delete", Row{"id": id}, 0)
	}
}

func TestContinueNodeDrain(t *testing.T) {
	x := site(t, "node_drain")
	n := x.node("entry", "192.0.2.1")
	id := n.I("id")
	retry := Row{"id": id, "drainOnly": true}
	x.member("node/update", retry, 403)
	x.adminAPI("node/update", retry, 409)
	tid := x.tunnel("direct", id, 0)
	x.grant(tid)
	fid := x.rule(tid, "waiting", 15001)
	for i := 0; i < 6; i++ {
		x.rule(tid, fmt.Sprintf("paused-%d", i), 15002+i)
	}
	x.exec("UPDATE forward SET status=IF(id=?,-2,0), forward_engine='nftables',effective_engine='nftables',confirmed_rev=1,desired_rev=1,policy_epoch=1 WHERE tunnel_id=?", fid, tid)
	x.exec("INSERT INTO rule_intent(owner_kind,owner_id,intent,reason,policy_epoch,updated_at) SELECT 'forward',id,'paused','manual-pause',1,? FROM forward", millis())
	x.exec("UPDATE node SET nft_enabled=1, nft_admin_state='READY' WHERE id=?", id)
	x.adminAPI("node/update", retry, 409)
	x.adminAPI("node/update", x.disableNode(n.I("id")), 202)
	x.managed = true
	x.permissions.Connected = func(n int64) (wire.Site, string, bool) {
		info, ok := x.info(n)
		return wire.Site{InstallationID: "lab", InstanceID: "entry-1", NodeID: n}, info.ID, ok
	}
	if x.int("SELECT COUNT(*) FROM forward WHERE effective_engine='nftables'") != 7 {
		t.Fatal("request performed switches synchronously")
	}
	if err := x.resumeNodeDrains(x.ctx); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM forward WHERE status=0 AND effective_engine='gost'") != 6 {
		x.nodeDrains.Range(func(k, v any) bool { t.Log(k, v); return true })
		t.Fatal("pending rule blocked later migrations")
	}
	x.exec("UPDATE node SET name='renamed',port_end=31999 WHERE id=?", id)
	x.adminAPI("node/update", Row{"id": id, "drainOnly": true, "name": "old"}, -1)
	if err := x.resumeNodeDrains(x.ctx); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM node WHERE id=? AND nft_admin_state='DRAINING' AND name='renamed' AND port_end=31999", id) != 1 {
		t.Fatal("pending rule or latest configuration lost")
	}
	nft := x.one("SELECT id,nft_policy_epoch FROM node WHERE id=?", id)
	p := x.drainProgress(nft)
	if p.remaining != 1 || p.attention || !strings.Contains(p.message, "waiting") {
		t.Fatal("short wait incorrectly reported", p)
	}
	p.since = time.Now().Add(-4 * time.Minute)
	p.next = time.Time{}
	x.nodeDrains.Store(id, p)
	if err := x.resumeNodeDrains(x.ctx); err != nil {
		t.Fatal(err)
	}
	v := Row(x.adminAPI("node/list", Row{}, 0).list()[0].(map[string]any))
	alert, ok := v["nftDrain"].(map[string]any)
	if !ok || !Row(alert).Bool("attention") || v.I("nftActiveCount") != 1 {
		t.Fatal("missing stalled rule", v)
	}
	x.exec("UPDATE forward SET status=0 WHERE id=?", fid)
	// No browser and no second update. Use the production worker loop.
	x.worker("node-drain", 100*time.Millisecond, x.resumeNodeDrains)
	deadline := time.Now().Add(8 * time.Second)
	for x.int("SELECT COUNT(*) FROM node WHERE id=? AND nft_admin_state='OFF'", id) == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if x.int("SELECT COUNT(*) FROM forward WHERE tunnel_id=? AND status=0 AND effective_engine='gost'", tid) != 7 {
		t.Fatal("automatic retry did not preserve paused rules")
	}
	x.adminAPI("node/update", retry, 409)
	if x.int("SELECT COUNT(*) FROM node WHERE id=? AND nft_admin_state='OFF' AND nft_enabled=0 AND name='renamed' AND port_end=31999", id) != 1 {
		t.Fatal("drain not finalized or configuration overwritten")
	}
}

func TestNodeDrainRestartAndResources(t *testing.T) {
	x := site(t, "node_auto")
	entry := x.node("entry", "192.0.2.1")
	exit := x.node("exit", "192.0.2.2")
	from, to := entry.I("id"), exit.I("id")
	x.adminAPI("forward-chain/create", Row{"name": "game", "inNodeId": from, "inPort": 21480, "protocol": "udp", "targetHost": "192.0.2.16", "targetPort": 443, "hops": []route.Hop{{NodeIDs: []int64{to}}}}, 0)
	x.exec("UPDATE forward_chain SET status=0,chain_engine='nftables',effective_engine='nftables',confirmed_rev=1,desired_rev=1,policy_epoch=1")
	x.exec("UPDATE node SET nft_enabled=1,nft_admin_state='READY'")
	for _, n := range []Row{entry, exit} {
		x.adminAPI("node/update", x.disableNode(n.I("id")), 202)
	}
	// The exit is unavailable. Both nodes share the same chain.
	x.managed = true
	x.online[to] = false
	if err := x.resumeNodeDrains(x.ctx); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM node WHERE nft_admin_state='DRAINING'") != 2 || x.int("SELECT COUNT(*) FROM engine_switch") != 0 {
		t.Fatal("lost the existing configuration while offline")
	}
	for _, n := range x.mustRows("SELECT id,nft_policy_epoch FROM node") {
		p := x.drainProgress(n)
		if p.attention || p.delay != nodeDrainPeriod || !strings.Contains(p.message, "exit") {
			t.Fatal("the shared chain must produce the same retry decision on both nodes", p)
		}
	}
	// Recreate the panel with the original database and no progress hints.
	x.online[to] = true
	a, err := New(x.DB, x.Config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	a.info, a.rpc, a.readyKeys = x.info, x.rpc, x.readyKeys
	a.managed = true
	a.ready.Store(true)
	for _, id := range []int64{from, to} {
		i, _ := a.info(id)
		cap, _ := x.live(id)
		a.recordCapability(i, cap.CapabilityReport)
	}
	x.App = a
	if err = a.resumeNodeDrains(x.ctx); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM forward_chain WHERE status=0 AND chain_engine='gost' AND effective_engine='gost'") != 1 || x.int("SELECT COUNT(*) FROM engine_switch") != 1 {
		a.nodeDrains.Range(func(k, v any) bool { t.Log(k, v); return true })
		t.Fatal("shared chain was not migrated exactly once")
	}
	if err = a.resumeNodeDrains(x.ctx); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM node WHERE nft_admin_state='OFF'") != 2 {
		t.Fatal("nodes not finalized")
	}
	// An old resource can outlive its rule. OFF requires retirement evidence.
	x.exec("UPDATE node SET nft_enabled=1,nft_admin_state='READY' WHERE id=?", to)
	x.exec(`INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,generation,role,port,protocol,state,target_json)
		VALUES(?,'old','chain',1,1,'exit',15102,'udp','draining','[]')`, to)
	x.adminAPI("node/update", x.disableNode(to), 202)
	if err = a.resumeNodeDrains(x.ctx); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM node WHERE nft_admin_state='DRAINING' AND id=?", to) != 1 {
		t.Fatal("old resource was ignored")
	}
	cur := x.one("SELECT id,nft_policy_epoch FROM node WHERE id=?", to)
	if a.finishNodeDrain(x.ctx, to, cur.I("nft_policy_epoch")).Code == 0 {
		t.Fatal("outstanding resource accepted")
	}
	x.exec("DELETE FROM engine_resource WHERE node_id=?", to)
	if a.finishNodeDrain(x.ctx, to, cur.I("nft_policy_epoch")-1).Code == 0 {
		t.Fatal("stale policy finalized a later drain")
	}
	x.adminAPI("node/update", Row{"id": to, "drainOnly": true}, 202)
	if err = x.resumeNodeDrains(x.ctx); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM node WHERE nft_admin_state='OFF'") != 2 {
		t.Fatal("old resource confirmation not recognized")
	}
}
