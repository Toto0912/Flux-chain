//go:build dbtest

package httpapi

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// An interrupted port change and the existing service must both retire.
// Draining the node must not reinstate the expired grant or open a listener.
func TestExpiredForwardDrainsAfterInterruptedEdit(t *testing.T) {
	x := site(t, "expired_drain")
	n := x.nftNode(1)
	tid := x.tunnel("direct", n, 0)
	gr := x.grant(tid)
	id := x.rule(tid, "svc", 16001)
	x.managed = true
	x.permissions.Connected = func(i int64) (wire.Site, string, bool) {
		si, ok := x.info(i)
		return wire.Site{InstallationID: "lab", InstanceID: "inst-1", NodeID: i}, si.ID, ok
	}
	x.exec("UPDATE forward SET status=-3,forward_engine='nftables',effective_engine='nftables',confirmed_rev=1,desired_rev=2,policy_epoch=2 WHERE id=?", id)
	x.exec("INSERT INTO rule_intent(owner_kind,owner_id,intent,reason,policy_epoch,updated_at) VALUES ('forward',?,'enabled','manual',2,?)", id, millis())
	x.exec("INSERT INTO engine_operation(op_id,owner_kind,owner_id,operation_kind,rev,policy_epoch,phase)VALUES('old','forward',?,'create',1,1,'CONFIRMED'),('waiting','forward',?,?,2,2,'APPLY_UNCONFIRMED')", id, id, "edit")
	x.exec("INSERT INTO forward_operation (forward_id,token,target_tunnel,old_entry,old_name,new_entry,new_name,engine_op_id) VALUES (?,?,?,?,'svc',?,'svc','waiting')", id, wire.ID(), tid, n, n)
	for index, v := range []struct {
		op, state, phase string
		port             int
	}{{"old", "active", "ACTIVE", 16001}, {"waiting", "prepared", "UNCONFIRMED", 16002}} {
		x.exec("INSERT INTO node_port_reservation(owner_kind,owner_id,node_id,port,reservation_id,phase,updated_at) VALUES('forward',?,?,?,?,?,?)", id, n, v.port, v.op, v.phase, millis())
		for j, proto := range []string{"tcp", "udp"} {
			x.exec("INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,generation,policy_epoch,token,role,protocol,port,state,op_id,meter_epoch)VALUES(?,?,'forward',?,?,?,?,'forward',?,?,?,?,1)", n, fmt.Sprintf("f-%d-%s", index, proto), id, index+1, index+1, index*2+j+1, proto, v.port, v.state, v.op)
		}
	}
	missing := true
	call := x.rpc
	x.rpc = func(ctx context.Context, node int64, sid, method string, in, out any) error {
		if method != "NftFenceService" && method != "NftRetirePlan" {
			return call(ctx, node, sid, method, in, out)
		}
		q := in.(nft.PlanRequest)
		phase := "FENCED"
		if q.Action == "retire" {
			if missing {
				return context.DeadlineExceeded
			}
			phase = "RETIRED"
		}
		r := nft.PlanReceipt{NodeID: n, SessionID: sid, Owner: q.Owner, CommandID: q.CommandID, OperationID: q.OperationID, Revision: q.Revision, PolicyEpoch: q.PolicyEpoch, Action: q.Action, InstanceID: "inst-1", BootID: "boot", NetNS: "test-net", Phase: phase, Success: true}
		for _, v := range q.ResourceIDs {
			r.ResourceResults = append(r.ResourceResults, nft.ResourceStatus{ResourceID: v})
		}
		return wire.Convert(r, out)
	}
	x.exec("UPDATE user_tunnel SET exp_time=? WHERE id=?", millis()-1, gr.I("id"))
	if e := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		l, err := billing.Lock(x.ctx, tx, x.uid)
		if err != nil {
			return err
		}
		g, err := l.Grant(gr.I("id"))
		if err != nil {
			return err
		}
		return l.Expire(g)
	}); e != nil {
		t.Fatal("expire", e)
	}

	if err := x.processForward(x.ctx, id); err == nil || x.int("SELECT COUNT(*) FROM node_port_reservation") != 2 || x.int("SELECT COUNT(*) FROM engine_resource") != 4 {
		t.Fatal("missing retirement acknowledgement must keep both port claims", err)
	}
	missing = false
	if err := x.processForward(x.ctx, id); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM node_port_reservation") != 1 || x.int("SELECT port FROM node_port_reservation WHERE phase='ACTIVE'") != 16001 {
		t.Fatal("only the paused rule should own a port")
	}
	// The paused rule adds no monitoring load when switched back to GOST.
	other := x.tunnel("busy", n, 0)
	x.grant(other)
	for fid, count := range map[int64]int{id: 2, x.rule(other, "busy", 16111): 6} {
		var targets []string
		for i := 0; i < count; i++ {
			targets = append(targets, fmt.Sprintf("203.0.113.%d:7777", i+1))
		}
		opts := healthOptions{Enabled: true, TCP: true, Interval: 5, Timeout: 5, UDPMode: "off"}
		v, err := opts.normalize(targets, "fifo")
		if err != nil {
			t.Fatal(err)
		}
		x.exec("UPDATE forward SET remote_addr=?,target_health_config=? WHERE id=?", strings.Join(targets, ","), v, fid)
	}
	owner := nft.OwnerRef{Kind: "forward", ID: id}
	if r := x.toGost(x.ctx, owner, 1); r.Code != 409 {
		t.Fatal("stale revision accepted", r)
	}
	if r := x.toGost(x.ctx, owner, 2); r.Code != 0 {
		t.Fatal("drain refused", r)
	}
	if x.int("SELECT COUNT(*) FROM forward f JOIN rule_intent i ON i.owner_id=f.id AND i.owner_kind='forward' WHERE f.id=? AND f.status=0 AND f.effective_engine='gost' AND f.in_port=16001 AND i.intent='disabled' AND i.reason='expired'", id) != 1 ||
		x.int("SELECT COUNT(*) FROM resource_authority")+x.int("SELECT COUNT(*) FROM node_port_reservation")+x.int("SELECT COUNT(*) FROM engine_resource")+x.int("SELECT status FROM user_tunnel WHERE id=?", gr.I("id")) != 0 {
		t.Fatal("handoff leaked ports or re-enabled an expired rule")
	}
	x.member("forward/resume", Row{"id": id}, -1)
}

func TestReplacedPausedPort(t *testing.T) {
	x := site(t, "paused_port")
	n := x.nftNode(1)
	tid := x.tunnel("direct", n, 0)
	id := x.rule(tid, "paused", 16001)
	x.managed = true
	x.exec("UPDATE forward SET status=0, effective_engine='nftables', forward_engine='nftables' WHERE id=?", id)
	x.exec("INSERT INTO engine_operation(op_id,owner_kind,owner_id,operation_kind,rev,policy_epoch,phase) VALUES('old','forward',?,'create',1,1,'DONE')", id)
	x.exec("INSERT INTO node_port_reservation(owner_kind,owner_id,node_id,port,reservation_id,phase,updated_at) VALUES('forward',?,?,16001,'old','ACTIVE',?)", id, n, millis())
	// Model the next confirmed edit with no old physical row left. A
	// reservation with a pending transfer must survive a background pass.
	x.exec("UPDATE forward SET confirmed_rev=3,desired_rev=3,in_port=16003 WHERE id=?", id)
	x.exec("INSERT INTO engine_operation(op_id,owner_kind,owner_id,operation_kind,rev,policy_epoch,phase)VALUES('new','forward',?,'edit',3,3,'CONFIRMED')", id)
	x.exec("UPDATE node_port_reservation SET phase='DRAINING',resource_ref='transfer' WHERE port=16001")
	x.exec("INSERT INTO node_port_reservation(owner_kind,owner_id,node_id,port,reservation_id,phase,updated_at) VALUES('forward',?,?,16003,'new','ACTIVE',?)", id, n, millis())
	if err := x.drainOld(x.ctx); err != nil || x.int("SELECT COUNT(*) FROM node_port_reservation") != 2 {
		t.Fatal("released before handoff", err)
	}
	x.exec("UPDATE node_port_reservation SET resource_ref=NULL WHERE port=16001")
	if err := x.drainOld(x.ctx); err != nil || x.int("SELECT COUNT(*) FROM node_port_reservation") != 1 || x.int("SELECT port FROM node_port_reservation") != 16003 {
		t.Fatal("wrong reservation after edit", err)
	}

}
