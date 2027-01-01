//go:build dbtest

package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"sync"
	"testing"
	"time"
)

func (x *testSite) simulatedLease(node, tid, gid int64, port int) (int64, nft.UsageBatch) {
	id := x.rule(tid, fmt.Sprint("nft", port), port)
	x.exec("UPDATE forward SET effective_engine='nftables',forward_engine='nftables',policy_epoch=3,confirmed_rev=1,desired_rev=1 WHERE id=?", id)
	b := nft.UsageBatch{NodeID: node, InstanceID: fmt.Sprint("inst-", node), ResourceID: fmt.Sprint("rid-", id), BindingID: fmt.Sprint("usage-", id), MeterEpoch: 2, MeterBasis: "nft_ip_bytes", PolicyEpoch: 1, SampledAt: millis(), RawD: "1", RawU: "0", Seq: 1}
	x.exec("INSERT INTO engine_usage_binding(binding_id,owner_kind,owner_id,node_id,forward_id,user_id,user_tunnel_id,tunnel_id,flow_mode,traffic_ratio,source_version) VALUES(?,'forward',?,?,?,?,?,?,2,1.5,'2.0.0')", b.BindingID, id, node, id, x.uid, gid, tid)
	x.exec("INSERT INTO engine_resource(owner_kind,owner_id,node_id,resource_id,generation,policy_epoch,token,role,port,protocol,state,meter_epoch,binding_id,lease_until) VALUES('forward',?,?,?,1,3,?,'forward',?,'tcp','active',2,?,?)", id, node, b.ResourceID, id, port, b.BindingID, millis()+30000)
	return id, b
}
func TestMeterReplayAndSettlement(t *testing.T) {
	x := site(t, "meter")
	n := x.nftNode(1)
	tid := x.tunnel("meter", n, 0)
	gid := x.grant(tid).I("id")
	x.exec("UPDATE tunnel SET traffic_ratio=1.5,flow=2 WHERE id=?", tid)
	f, b := x.simulatedLease(n, tid, gid, 16001)
	goID := x.rule(tid, "plain", 16002)
	for table, id := range map[string]int64{"user": x.uid, "user_tunnel": gid} {
		x.exec("UPDATE "+table+" SET in_flow=99,out_flow=70,settled_period=202001 WHERE id=?", id)
	}
	// A v2 rollover follows the recorded boundary, not the legacy month label.
	period := billing.Period(time.Now(), 31)
	reset := time.Date(int(period/100), time.Month(period%100)+1, 0, 0, 0, 0, 0, billing.Zone)
	from := time.Date(reset.Year(), reset.Month(), 0, 0, 0, 0, 0, billing.Zone)
	for kind, id := range map[string]int64{"user": x.uid, "grant": gid} {
		x.exec("UPDATE billing_balance_state SET period_id=?,next_reset_at=? WHERE subject_kind=? AND subject_id=?", from.UnixMilli(), reset.UnixMilli(), kind, id)
		x.exec("UPDATE billing_period SET period_id=?,end_at=?,in_flow=99,out_flow=70 WHERE subject_kind=? AND subject_id=?", from.UnixMilli(), reset.UnixMilli(), kind, id)
	}
	i, _ := x.info(n)
	ask := func(b nft.UsageBatch) bool {
		b.Digest = nft.ComputeUsageDigest(b)
		req := wire.UsageReport{UsageBatch: b, AckVersion: 2}
		r := x.acceptMeter(x.ctx, i, req)
		if r.Status != 200 {
			return false
		}
		var ack wire.UsageACK
		if json.Unmarshal(r.Body, &ack) != nil || ack != wire.ACK(b) {
			t.Error("incomplete ACK")
		}
		return true
	}
	// A confirmed deadlock may be retried. Other MySQL failures carry
	// no proof of rollback on the wire.
	for _, fail := range []bool{true, false} {
		code := "SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO=1213"
		if !fail {
			code = "SIGNAL SQLSTATE '45000' SET MYSQL_ERRNO=1644"
		}
		x.exec("CREATE TRIGGER meter_stop BEFORE UPDATE ON forward FOR EACH ROW " + code)
		row := b
		row.Digest = nft.ComputeUsageDigest(row)
		a := x.acceptMeter(x.ctx, i, wire.UsageReport{UsageBatch: row, AckVersion: 2})
		ev := []byte(fmt.Sprintf(`{"n":"%d_%d_%d_tcp","d":1,"u":0}`, goID, x.uid, gid))
		g := x.upload(x.ctx, i, ev)
		if a.Status == 200 || g.Status == 200 || a.RolledBack != fail || g.RolledBack != fail || fail && (g.Status != 409 || a.Status != 409) {
			t.Fatal("unsafe retry", a, g)
		}
		x.exec("DROP TRIGGER meter_stop")
		if x.int("SELECT count(*) FROM engine_usage_cursor") != 0 || x.int("SELECT in_flow FROM user WHERE id=?", x.uid) != 99 {
			t.Fatal("uncommitted charge")
		}
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s := []byte(fmt.Sprintf(`{"n":"%d_%d_%d_tcp","d":1,"u":0}`, goID, x.uid, gid))
		for range 2 {
			if r := x.upload(x.ctx, i, s); r.Status != 200 {
				t.Error("usage", r.Status)
			}
		}
	}()
	second := b
	second.Seq, second.RawD = 2, "2"
	go func() {
		defer wg.Done()
		if !ask(b) || !ask(second) || !ask(second) {
			t.Error("ACK lost")
		}
	}()
	wg.Wait()
	if x.int("SELECT in_flow FROM forward WHERE id=?", f) != 6 || x.int("SELECT in_flow FROM forward WHERE id=?", goID) != 4 {
		t.Fatal("rounding", x.mustRows("select id,in_flow from forward"))
	}
	for table, id := range map[string]int64{"user": x.uid, "user_tunnel": gid} {
		row := x.one("SELECT * FROM "+table+" WHERE id=?", id)
		if row.I("settled_period") != billing.Period(time.Now(), 31) || row.I("in_flow") != 10 || row.I("out_flow") != 0 {
			t.Error("settlement", table, row.I("in_flow"), row.I("out_flow"), row.I("settled_period"))
		}
	}
	blocked := func() int64 { return x.int("SELECT meter_blocked FROM engine_resource WHERE owner_id=?", f) }
	conflict := second
	conflict.RawD = "3"
	if ask(conflict) || ask(b) || blocked() != 0 {
		t.Fatal("conflict")
	}
	next := second
	next.Seq = 4
	if ask(next) || blocked() != 1 {
		t.Fatal("gap")
	}
	next.Seq = 3
	next.RawD = "1"
	if ask(next) || blocked() != 1 {
		t.Fatal("regression")
	}
	next.RawD = "2"
	next.CounterGap = true
	if ask(next) {
		t.Fatal("unproved gap")
	}
	next.CounterRecovered = true
	next.RawD = "3"
	if ask(next) {
		t.Fatal("estimated usage")
	}
	next.RawD = "2"
	if !ask(next) || blocked() != 0 {
		t.Fatal("valid recovery")
	}
	next.Seq++
	next.CounterGap, next.CounterRecovered = false, false
	next.InstanceID = "other"
	next.Digest = nft.ComputeUsageDigest(next)
	if billing.Meter(x.ctx, x.DB, n, "other", next) == nil || blocked() != 1 {
		t.Fatal("instance changed")
	}
	next.InstanceID = "inst-1"
	next.RawD = "4"
	if !ask(next) || blocked() != 0 || x.int("SELECT in_flow FROM forward WHERE id=?", f) != 12 {
		t.Fatal("next batch")
	}
	_, z := x.simulatedLease(n, tid, gid, 16003)
	z.CounterRecovered, z.CounterGap = true, true
	z.RawD = "0"
	if !ask(z) {
		t.Fatal("initial double zero")
	}
	x.exec("UPDATE engine_usage_binding SET settlement_status='SETTLED' WHERE binding_id=?", b.BindingID)
	x.exec("DELETE FROM engine_resource WHERE owner_id=?", f)
	if !ask(next) {
		t.Fatal("settled duplicate")
	}
	next.Seq++
	if ask(next) {
		t.Fatal("settled stream")
	}
}

func TestLeaseIndependentNodes(t *testing.T) {
	x := site(t, "lease")
	delayed := make(chan struct{})
	started := make(chan struct{})
	active := x.nftNode(1)
	slow := x.nftNode(2)
	for _, n := range []int64{active, slow} {
		tid := x.tunnel(fmt.Sprint("lease", n), n, 0)
		gid := x.grant(tid).I("id")
		count := 1
		if n == active {
			count = 129
		}
		for i := 0; i < count; i++ {
			x.simulatedLease(n, tid, gid, 17000+i)
		}
	}
	var sizes []int
	x.rpc = func(ctx context.Context, n int64, sid, method string, in, out any) error {
		req := in.(nft.PlanRequest)
		if method == "NftClockSync" {
			if n == slow {
				close(started)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-delayed:
				}
			}
			*out.(*nft.ClockSyncReceipt) = nft.ClockSyncReceipt{SessionID: sid, NodeID: n, InstanceID: fmt.Sprint("inst-", n), Success: true, ClockEpoch: 1, SyncID: req.SyncID, NodeMonoMs: 1000}
			return nil
		}
		if n == active {
			sizes = append(sizes, len(req.ResourceIDs))
		}
		r := nft.PlanReceipt{NodeID: n, SessionID: sid, InstanceID: fmt.Sprint("inst-", n), Success: true, LeaseVersion: 2, ClockEpoch: 1, Phase: "LEASE_RENEWED", OperationID: req.OperationID}
		for _, k := range req.ResourceIDs {
			var id uint16
			fmt.Sscanf(k, "rid-%d", &id)
			s := nft.ResourceStatus{ResourceID: k, Token: id, Generation: 1, PolicyEpoch: 3, Present: true, Verified: true, LeaseRemaining: 87}
			if id == 23 {
				s.Reason = "USAGE_PENDING"
				s.Verified = false
				s.LeaseRemaining = 0
			}
			r.ResourceResults = append(r.ResourceResults, s)
		}
		*out.(*nft.PlanReceipt) = r
		return nil
	}
	if e := x.scanLeases(x.ctx); e != nil {
		t.Fatal(e)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("worker missing")
	}
	limit := time.Now().Add(1800 * time.Millisecond)
	for x.leases.running.busy(active) && time.Now().Before(limit) {
		time.Sleep(10 * time.Millisecond)
	}
	if x.leases.running.busy(active) || !x.leases.running.busy(slow) {
		t.Fatal("slow node blocked healthy renewals")
	}
	close(delayed)
	x.tasks.Wait()
	if len(sizes) != 2 || sizes[0] != 128 || sizes[1] != 1 {
		t.Fatal(sizes)
	}
	if x.int("SELECT count(*) FROM engine_resource WHERE node_id=? AND lease_until>?", active, millis()+60000) != 128 {
		t.Fatal("lost confirmations")
	}
	if x.leases.load(engine.Resource{Node: active, ID: "rid-23", Generation: 1}).Reason != "USAGE_PENDING" {
		t.Fatal("missing reason")
	}
	x.exec("UPDATE user_tunnel SET status=0 WHERE user_id=?", x.uid)
	grants, err := engine.Grants(x.ctx, x.DB, active)
	if err != nil || len(grants) != 129 {
		t.Fatal("grant count", err)
	}
	for _, g := range grants {
		if g.Limit != 0 {
			t.Fatal("disabled")
		}
	}
}
