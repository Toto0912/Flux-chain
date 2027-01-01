//go:build dbtest

package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"strings"
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestExpiryIsolation(t *testing.T) {
	x := site(t, "expiry_retry")
	x.DB.SetMaxOpenConns(1)
	x.DB.SetMaxIdleConns(1)
	x.exec("UPDATE user SET exp_time=1 WHERE id=?", x.uid)
	add := func(name string) int64 {
		return x.exec("INSERT INTO user(created_time,exp_time,flow,flow_reset_time,num,pwd,role_id,status,user) VALUES(1,1,1,1,1,'fixture',1,1,?)", name)
	}
	middle, last := add("conflict"), add("other")
	x.exec(`CREATE TRIGGER fail_expiry BEFORE UPDATE ON user FOR EACH ROW
BEGIN
 IF NEW.user='member' AND NEW.status=0 AND COALESCE(@rolled,0)=0 THEN
  SET @rolled=1;
  SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO=1213,MESSAGE_TEXT='retry only this transaction';
 ELSEIF NEW.user='conflict' AND NEW.status=0 THEN
  SET @blocked=COALESCE(@blocked,0)+1;
  SIGNAL SQLSTATE '45000' SET MYSQL_ERRNO=1644,MESSAGE_TEXT='permanent error';
 END IF;
END`)
	if err := x.accounts(x.ctx); err == nil {
		t.Fatal("suppressed transaction failure")
	}
	if x.int("SELECT status FROM user WHERE id=?", x.uid) != 0 || x.int("SELECT status FROM user WHERE id=?", middle) != 1 || x.int("SELECT status FROM user WHERE id=?", last) != 0 || x.int("SELECT @blocked") != 1 || x.lastHour.Load() != 0 {
		t.Errorf("unexpected expiry or bootstrap checkpoint: %v", x.mustRows("SELECT id,status FROM user ORDER BY id"))
	}
	x.exec("DROP TRIGGER fail_expiry")
	if err := x.accounts(x.ctx); err != nil || x.int("SELECT COUNT(*) FROM user WHERE role_id<>0 AND status=1") != 0 || x.lastHour.Load() == 0 {
		t.Fatal("bootstrap did not retry", err)
	}
	if x.int("SELECT COUNT(*) FROM statistics_flow WHERE user_id=?", x.uid) != 1 {
		t.Fatal("duplicate statistics after retry")
	}
}

func (x *testSite) reportUsage(node, id, uid, gid int64, proto string, d, u int64) int {
	i, _ := x.info(node)
	raw, _ := json.Marshal(wire.TrafficReportItem{N: fmt.Sprintf("%d_%d_%d_%s", id, uid, gid, proto), D: d, U: u})
	if status := x.reports(x.ctx, i, wire.Report{Type: wire.Upload, Session: i.ID, Data: raw}).Status; status != 400 {
		x.t.Fatalf("legacy upload entered production router %d", status)
	}
	return x.upload(x.ctx, i, raw).Status
}

func TestBillingAuthorityAndDirection(t *testing.T) {
	x := site(t, "bill_review")
	n1, n2 := x.nftNode(1), x.nftNode(2)
	tid := x.tunnel("pair", n1, n2)
	g := x.grant(tid)
	gid := g.I("id")
	id := x.rule(tid, "sample", 14000)
	x.exec("UPDATE forward SET out_port=15000 WHERE id=?", id)
	x.exec("UPDATE tunnel SET traffic_ratio=0.5,flow=2 WHERE id=?", tid)
	x.exec("UPDATE user SET settled_period=200001,flow_reset_time=1,in_flow=501,out_flow=109 WHERE id=?", x.uid)
	x.exec("UPDATE user_tunnel SET settled_period=200001,flow_reset_time=1,in_flow=931,out_flow=555 WHERE id=?", gid)
	// This case exercises charging immediately after a scheduled boundary.
	// The legacy display month alone cannot advance a v2 account. Carrying
	// a historical v1 balance with no due plan is tested by the migration suite.
	now := time.Now().In(store.Shanghai)
	reset := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, store.Shanghai)
	from := reset.AddDate(0, -1, 0)
	for kind, key := range map[string]int64{"user": x.uid, "grant": gid} {
		x.exec("UPDATE billing_balance_state SET period_id=?,next_reset_at=? WHERE subject_kind=? AND subject_id=?", from.UnixMilli(), reset.UnixMilli(), kind, key)
		x.exec("UPDATE billing_period SET period_id=?,end_at=?,reset_day=1 WHERE subject_kind=? AND subject_id=?", from.UnixMilli(), reset.UnixMilli(), kind, key)
	}
	if x.reportUsage(n1, id, x.uid, gid, "tcp", 7, 19) != 200 {
		t.Fatal("upload")
	}
	for tbl, key := range map[string]int64{"user": x.uid, "user_tunnel": gid, "forward": id} {
		r := x.one("SELECT in_flow,out_flow FROM "+tbl+" WHERE id=?", key)
		if r.I("in_flow") != 6 || r.I("out_flow") != 18 {
			t.Error(tbl, r)
		}
	}
	if x.reportUsage(n2, id, x.uid, gid, "tls", 0, 10) != 200 || x.reportUsage(n1, id, x.uid, gid, "tcp", 10, 0) != 200 {
		t.Fatal("report both ends")
	}
	x.exec("INSERT INTO statistics_flow(user_id,flow,total_flow,time,created_time) VALUES(?,0,44,'00:00',?)", x.uid, time.Now().Add(-72*time.Hour).UnixMilli())
	if err := x.accounts(x.ctx); err != nil || x.int("SELECT flow FROM statistics_flow WHERE user_id=? ORDER BY id DESC LIMIT 1", x.uid) != 0 {
		t.Fatal("chart included stale history", err)
	}
	tid2 := x.tunnel("direct", n1, 0)
	g2 := x.grant(tid2)
	gid2 := g2.I("id")
	x.exec("UPDATE tunnel SET flow=1,traffic_ratio=1 WHERE id=?", tid2)
	x.exec("UPDATE user_tunnel SET num=1 WHERE id=?", gid2)
	body := Row{"id": id, "name": "direct", "tunnelId": tid2, "inPort": 14202, "remoteAddr": "203.0.113.42:80"}
	x.member("forward/update", x.reviewed(body), 0)
	row := x.one("SELECT * FROM forward WHERE id=?", id)
	if row["out_port"] != nil || row.I("in_flow") != 16 || row.I("out_flow") != 28 {
		t.Fatal("stale exit or counters reset")
	}
	if x.reportUsage(n2, id, x.uid, gid, "tls", 7, 19) != 403 || x.reportUsage(n1, id, x.uid, gid2, "tcp", 7, 19) != 200 || x.int("SELECT in_flow+out_flow FROM user_tunnel WHERE id=?", gid2) != 26 {
		t.Fatal("wrong owner or direction")
	}
	x.exec("UPDATE tunnel SET flow=2 WHERE id=?", tid2)
	if x.reportUsage(n1, id, x.uid, gid2, "udp", 7, 19) != 200 || x.int("SELECT in_flow+out_flow FROM user_tunnel WHERE id=?", gid2) != 78 {
		t.Fatal("second direction policy")
	}
	x.exec("INSERT INTO speed_limit(id,name,speed,tunnel_id,tunnel_name,created_time,status) VALUES(9,'pair',8,?,'pair',1,1)", tid2)
	x.exec("UPDATE user_tunnel SET speed_id=9 WHERE id=?", gid2)
	base := x.rpc
	applied := false
	x.rpc = func(ctx context.Context, node int64, sid, method string, in, out any) error {
		if method == "UpdateService" {
			raw, _ := json.Marshal(in)
			applied = strings.Contains(string(raw), `"limiter":"9"`)
		}
		return base(ctx, node, sid, method, in, out)
	}
	body["remoteAddr"] = "192.0.2.170:80"
	body["userId"] = 1
	x.adminAPI("forward/update", x.preparedEdit(x.admin, "forward", body), 0)
	if !applied || x.int("SELECT user_id FROM forward WHERE id=?", id) != x.uid {
		t.Fatal("delegate used administrator quota or limiter")
	}
	x.exec("UPDATE forward SET status=-2 WHERE id=?", id)
	calls := len(x.calls)
	body["name"] = "rejected while over quota"
	x.previewEdit(x.admin, "forward", body, -1)
	if len(x.calls) != calls {
		t.Fatal("quota-paused rule deployed")
	}
	form := Row{"name": "ratio", "id": tid, "flow": 1, "protocol": "tls", "tcpListenAddr": "[::]", "udpListenAddr": "[::]"}
	for _, r := range []float64{0, 0.04, 100.1, 0.1, 1.0, 100.0} {
		form["trafficRatio"] = r
		if r < 0.1 || r > 100 {
			x.previewEdit(x.admin, "tunnel", form, -1)
			continue
		}
		x.adminAPI("tunnel/update", x.preparedEdit(x.admin, "tunnel", form), 0)
		if x.int("SELECT traffic_ratio*10 DIV 1 FROM tunnel WHERE id=?", tid) != int64(r*10) {
			t.Error("ratio", r)
		}
	}
	form["flow"] = 3
	x.previewEdit(x.admin, "tunnel", form, -1)
}

func TestGostCandidateUsage(t *testing.T) {
	x := site(t, "bill_candidate")
	n1, n2 := x.nftNode(1), x.nftNode(2)
	from := x.tunnel("before", n1, 0)
	to := x.tunnel("after", n2, 0)
	prior := x.grant(from).I("id")
	next := x.grant(to).I("id")
	x.exec("UPDATE tunnel SET traffic_ratio=1,flow=1")
	id := x.rule(from, "sample", 14000)
	rpc := x.rpc
	seen := false
	x.rpc = func(ctx context.Context, node int64, sid, method string, in, out any) error {
		if node == n2 && method == "AddService" && !seen {
			seen = true
			if got := x.reportUsage(n2, id, x.uid, next, "tcp", 5, 8); got != 200 {
				t.Errorf("unbilled traffic before publish: %d", got)
			}
			if got := x.reportUsage(n1, id, x.uid, next, "tcp", 5, 8); got != 403 {
				t.Errorf("wrong node accepted: %d", got)
			}
		}
		return rpc(ctx, node, sid, method, in, out)
	}
	x.member("forward/update", x.reviewed(Row{"id": id, "name": "moved", "tunnelId": to, "remoteAddr": "203.0.113.9:7777"}), 0)
	if !seen || x.int("SELECT in_flow+out_flow FROM user_tunnel WHERE id=?", prior) != 0 || x.int("SELECT in_flow+out_flow FROM user_tunnel WHERE id=?", next) != 13 {
		t.Error("incorrect candidate attribution")
	}
	x.exec("UPDATE forward SET effective_engine='nftables',forward_engine='nftables' WHERE id=?", id)
	if x.reportUsage(n2, id, x.uid, next, "tcp", 3, 4) != 403 {
		t.Error("GOST report billed a confirmed nftables owner")
	}
	x.rpc = rpc
	x.adminAPI("forward-chain/create", Row{"name": "candidate", "inNodeId": n1, "protocol": "tcp", "remoteAddr": "203.0.113.7:1555", "hops": []Row{{"nodeIds": []int64{n2}}}}, 0)
	chain := x.one("SELECT * FROM forward_chain")
	cid := chain.I("id")
	x.exec("UPDATE forward_chain SET status=0,effective_engine='nftables',chain_engine='nftables',desired_rev=4 WHERE id=?", cid)
	x.exec("UPDATE forward SET status=-3,desired_rev=4 WHERE id=?", id)
	for _, kind := range []string{"forward", "chain"} {
		goal := chain.Copy()
		goal["in_node_id"] = n2
		if kind == "forward" {
			goal = x.one("SELECT * FROM forward WHERE id=?", id)
		}
		goal["effective_engine"] = "gost"
		goal["status"] = 1
		err := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
			task, e := engine.StartSwitch(x.ctx, tx, nft.OwnerRef{Kind: kind, ID: goal.I("id")}, "gost", 4, goal)
			if e != nil || kind == "chain" {
				return e
			}
			old := endpoint{Entry: n2, Name: fmt.Sprintf("%d_%d_%d", id, x.uid, next)}
			o := intent(old, old, goal, "deploy")
			o["switch_config"] = "{}"
			o["engine_op_id"] = task
			_, e = store.Insert(x.ctx, tx, "forward_operation", o)
			return e
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []struct {
		phase string
		rev   int
		code  int
	}{
		{"RETIRING_NFT", 4, 403}, {"DEPLOYING_GOST", 3, 403}, {"DEPLOYING_GOST", 4, 200}, {"RESTORING_NFT", 4, 403},
	} {
		x.exec("UPDATE engine_switch SET phase=?,revision=?", s.phase, s.rev)
		if got := x.reportUsage(n2, id, x.uid, next, "tcp", 1, 2); got != s.code {
			t.Errorf("forward %v=%d", s, got)
		}
		for _, n := range []int64{n1, n2} {
			i, _ := x.info(n)
			body, _ := json.Marshal(wire.TrafficReportItem{N: fmt.Sprintf("fc_%d_udp", cid), D: 3, U: 7})
			answer := x.reports(x.ctx, i, wire.Report{Type: wire.Upload, Session: i.ID, Data: body})
			if answer.Status != 400 {
				t.Fatal("v2 unexpectedly accepted legacy input")
			}
			answer = x.upload(x.ctx, i, body)
			want := s.code
			if n == n1 {
				want = 403
			}
			if answer.Status != want {
				t.Errorf("chain %v node=%d status=%d", s, n, answer.Status)
			}
		}
	}
	if x.int("SELECT in_flow+out_flow FROM forward WHERE id=?", id) != 16 || x.int("SELECT in_flow+out_flow FROM forward_chain WHERE id=?", cid) != 10 {
		t.Error("unverified switch billed")
	}

}
