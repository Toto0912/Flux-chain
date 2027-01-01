//go:build dbtest

package httpapi

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// Real plans, reservations, billing and retirement. Only the prepared
// readback comes from a test peer. Give both owner types the same ID.
type editHistory struct {
	*testSite
	kind, table string
	tid, gid    int64
	price       wire.Price
	prev        []wire.Meter
	jobs        []*engine.Job
	packets     []wire.Settlement
}

func historyFixture(x *testSite, chain bool) *editHistory {
	h := &editHistory{testSite: x, kind: "forward", table: "forward", price: wire.Price{PricingRev: 1, Ratio: "1.2", FlowMode: 2}}
	if x.int("SELECT COUNT(*) FROM node") == 0 {
		for n := 1; n <= 5; n++ {
			x.node(fmt.Sprint("n", n), fmt.Sprintf("192.0.2.%d", n))
		}
	}
	if chain {
		h.kind, h.table = "chain", "forward_chain"
		h.price.Ratio, h.price.FlowMode = "1", 1
		x.exec(`INSERT INTO forward_chain(id,user_id,name,in_node_id,in_port,target_host,target_port,hops_json,paths_json,endpoint_ports_json,created_time,updated_time,status,chain_engine,effective_engine)
  VALUES(9901,?,'chain',1,22000,'198.51.100.1',31001,'[]','[]','{}',1,1,1,'nftables','nftables')`, x.uid)
	} else {
		h.tid = x.tunnel("paired", 1, 0)
		h.gid = x.grant(h.tid).I("id")
		x.exec(`INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,remote_addr,created_time,updated_time,status,forward_engine,effective_engine)
   VALUES(9901,?,'member','ordinary',?,21000,'198.51.100.1:31001',1,1,1,'nftables','nftables')`, x.uid, h.tid)
	}
	x.exec("INSERT INTO rule_intent(owner_kind,owner_id,intent,reason,policy_epoch,updated_at) VALUES(?,9901,'enabled','created',1,1)", h.kind)
	return h
}

func (h *editHistory) must(e error) {
	h.t.Helper()
	if e != nil {
		h.t.Fatal(e)
	}
}

func (h *editHistory) compile(j *engine.Job) (engine.Ports, Row) {
	port := 31001 + len(h.jobs)
	target := fmt.Sprintf("198.51.100.1:%d", port)
	targets, e := engine.Parse([]string{target}, 4)
	h.must(e)
	j.Entry = 1
	if !j.Chain() {
		j.Order = []int64{1}
		j.Items = engine.Ordinary{ID: 9901, Node: 1, Port: 21000, Name: fmt.Sprintf("9901_%d_%d", h.uid, h.gid), Strategy: "fifo", TCP: "0.0.0.0", UDP: "0.0.0.0", Targets: targets}.Compile(j.Stamp)
		j.Next["remote_addr"] = target
		return engine.Ports{1: {21000}}, Row{"user_id": h.uid, "user_tunnel_id": h.gid, "tunnel_id": h.tid, "forward_id": 9901}
	}
	d := route.Definition{ID: 9901, Entry: 1, Port: 22000, Protocol: "udp", Strategy: "fifo", Mode: "tcp", NFT: true, Targets: []string{target},
		Nodes: map[int64]route.Row{}, Rule: route.Row{}, Groups: []route.Hop{{NodeIDs: []int64{2, 3}}, {NodeIDs: []int64{4, 5}}}}
	b := map[int64]engine.Binding{}
	j.Order = d.Members()
	slices.Reverse(j.Order)
	for _, id := range j.Order {
		ip := fmt.Sprintf("192.0.2.%d", id)
		d.Nodes[id] = route.Row{"server_ip": ip, "name": fmt.Sprint(id)}
		b[id] = engine.Binding{Listen: ip, SNAT: ip}
	}
	ports := map[int64]int{}
	layout, e := route.Allocate(d, func(id int64, _ string, _ int) (int, error) { ports[id]++; return ports[id] + 12000, nil })
	h.must(e)
	items, claims, e := (engine.Chain{Layout: layout, Targets: targets, Bindings: b}).Compile(j.Stamp, 0, "")
	h.must(e)
	j.Items = items
	meta := layout.PortData()
	meta["deploymentId"], meta["confirmedRevision"], meta["policyEpoch"] = j.Op, j.Rev, j.Epoch
	j.Next["endpoint_ports_json"] = route.Encode(meta)
	return claims, Row{"user_id": h.uid}
}

func (h *editHistory) edit() { h.deploy("edit") }

func (h *editHistory) deploy(mode string) {
	h.t.Helper()
	ctx := h.ctx
	old := h.one("SELECT * FROM " + h.table + " WHERE id=9901")
	var j *engine.Job
	var binding Row
	h.must(h.DB.Tx(ctx, func(tx *sql.Tx) error {
		var e error
		j, e = engine.Begin(ctx, tx, h.kind, 9901, mode, old, old.Copy(), false)
		if e != nil {
			return e
		}
		var ports engine.Ports
		ports, binding = h.compile(j)
		for _, n := range j.Order {
			j.Origins[n] = nft.Identity{InstanceID: fmt.Sprintf("instance-%d", n), BootID: "boot", NetNS: "test-net"}
		}
		return j.Register(ctx, tx, ports, binding, old)
	}))
	for _, id := range j.Order {
		p := engine.Peer{Node: id, SID: fmt.Sprint("session-", id), Identity: j.Origins[id]}
		q, e := j.Request(p, "prepare", j.Items[id])
		h.must(e)
		h.must(j.StartCommand(ctx, h.DB, p, q))
		r := nft.PlanReceipt{OperationID: j.Op, CommandID: q.CommandID, Owner: q.Owner, Revision: j.Rev, ObservedRevision: j.Rev, SessionID: p.SID, InstanceID: p.InstanceID, NodeID: id, NetNS: p.NetNS, BootID: p.BootID, Action: q.Action, StepID: q.StepID, PolicyEpoch: q.PolicyEpoch, RequestDigest: q.RequestDigest, Success: true, Complete: true, ActualDigest: "kernel", ClockEpoch: 1, LeaseVersion: 2, Phase: "PREPARED"}
		for i, it := range q.Items {
			r.ResourceResults = append(r.ResourceResults, nft.ResourceStatus{ResourceID: it.ResourceID, Present: true, Verified: true, Fenced: true, State: "prepared", Token: uint16(i + 1), Generation: j.Rev, PolicyEpoch: j.Epoch})
		}
		r.BindReadback()
		h.must(r.VerifyPlan(q, p.Identity))
		h.must(j.FinishCommand(ctx, h.DB, q, r, 0, nil))
	}
	h.must(h.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := j.Confirm(ctx, tx, millis()); e != nil {
			return e
		}
		if _, e := tx.ExecContext(ctx, "UPDATE engine_resource SET state='active' WHERE op_id=?", j.Op); e != nil {
			return e
		}
		col := "remote_addr"
		if j.Chain() {
			col = "endpoint_ports_json"
		}
		return store.RequireOne(ctx, tx, "UPDATE "+h.table+" SET confirmed_rev=?, "+col+"=? WHERE id=9901", j.Rev, j.Next.S(col))
	}))
	if len(h.prev) > 0 {
		h.retire()
	}
	h.prev = nil
	for _, it := range j.Items[1] {
		m := ingressMeter(j, wire.Site{InstallationID: "lab", NodeID: 1, InstanceID: j.Origins[1].InstanceID}, it, binding)
		h.must(h.DB.Tx(ctx, func(tx *sql.Tx) error { return billing.Register(ctx, tx, m, h.price, millis()) }))
		h.prev = append(h.prev, m)
	}
	h.jobs = append(h.jobs, j)
}

func (h *editHistory) send(p wire.Settlement) {
	r, e := billing.Settle(h.ctx, h.DB, p.Meter.Stream.Site, p, p.DueAt)
	h.must(e)
	if r.ACK == nil || !r.ACK.Matches(p) {
		h.t.Fatal("no ACK", r.Reason)
	}
}

func (h *editHistory) retire() {
	now := millis()
	for i, m := range h.prev {
		w, e := billing.Snapshot(h.ctx, h.DB, m.Stream.Site, h.uid, 128*1024*1024)
		h.must(e)
		p := wire.Settlement{Meter: m, Price: h.price, Seq: 1, PolicyEpoch: 1, DueAt: now + 5000, UserPeriod: w.UserBalance.Period}
		if h.gid > 0 {
			g, ok := w.Grant(h.gid)
			if !ok {
				h.t.Fatal("grant")
			}
			p.GrantPeriod = &g.Period
		}
		// The unused transport still needs its own terminal proof.
		if i == 0 {
			p.RawEnd = wire.Position{D: 1000, U: 500}
			p.Samples = []wire.MeterSample{{Order: 1, StartAt: now, EndAt: now + 5000, Raw: p.RawEnd}}
			p.Digest = p.Sum()
			h.send(p)
			h.packets = append(h.packets, p)
			p.Seq++
			p.RawStart = p.RawEnd
			p.Samples = nil
		}
		p.StreamFinal = true
		p.DueAt = now + 10000
		p.Stop = &wire.StopEvidence{StoppedAt: now + 5000, Proof: "closed", StepID: "stop", Final: p.RawEnd}
		p.Digest = p.Sum()
		h.send(p)
		h.packets = append(h.packets, p)
	}
	h.must(h.DB.Tx(h.ctx, func(tx *sql.Tx) error {
		rows, e := store.Rows(h.ctx, tx, "SELECT * FROM engine_resource WHERE state='draining' AND owner_kind=? AND owner_id=9901 FOR UPDATE", h.kind)
		if e != nil {
			return e
		}
		if e = store.RetireBindings(h.ctx, tx, rows, false, now+11000); e != nil {
			return e
		}
		_, e = tx.ExecContext(h.ctx, "DELETE FROM engine_resource WHERE state='draining' AND owner_kind=? AND owner_id=9901", h.kind)
		return e
	}))
}

func (h *editHistory) preview(want int) DeploymentReport {
	h.t.Helper()
	r, e := h.PreviewDeployments(h.ctx, DeploymentCursor{})
	h.must(e)
	if r.Eligible != want || want > 0 && r.Bytes == 0 {
		h.t.Fatalf("expected %d eligible, got %+v", want, r)
	}
	return r
}

func TestDeploymentHistoryPreview(t *testing.T) {
	h := historyFixture(site(t, "deployment_history"), false)
	h.deploy("create")
	for i := 0; i < 10; i++ {
		if i == 5 {
			h.exec("UPDATE engine_owner_floor SET max_rev=max_rev+9")
		}
		h.edit()
	}
	r := h.preview(2)
	if r.Skipped["recent"] != 8 || r.Nodes != 2 || r.Commands != 2 || r.Skipped["otherOperation"] != 1 || h.int("SELECT COUNT(*) FROM engine_operation") != 11 {
		t.Fatal(r)
	}
	latest := h.jobs[len(h.jobs)-1]
	h.exec("UPDATE engine_owner_floor SET max_rev=max_rev-1")
	h.preview(0)
	h.exec("UPDATE engine_owner_floor SET max_rev=max_rev+1")
	h.exec("UPDATE engine_operation_command SET phase='PLANNED' WHERE op_id=?", latest.Op)
	h.preview(0)
	h.exec("UPDATE engine_operation_command SET phase='PREPARED' WHERE op_id=?", latest.Op)
	h.preview(2)
	h.exec("UPDATE engine_operation_node SET ack=0 WHERE op_id=?", h.jobs[2].Op)
	h.preview(1)
	h.exec("DELETE FROM meter_receipt WHERE stream_key=?", h.packets[5].Meter.Stream.Key())
	h.preview(0)
}

func (h *editHistory) setupCleanup(t *testing.T) {
	h.Config.StateDir = t.TempDir()
	h.CheckLock = func(context.Context) error { return nil }
	h.managed = true
	h.loadDeploymentSetting("lab")
}
func TestDeploymentHistoryCollection(t *testing.T) {
	h := historyFixture(site(t, "deployment_cleanup"), true)
	for i := 0; i < 11; i++ {
		h.edit()
	}
	h.setupCleanup(t)
	h.must(h.collectDeployments(h.ctx))
	h.preview(3)
	h.must(h.SetDeploymentCleanup(h.ctx, true))
	h.exec("UPDATE node_port_reservation SET resource_ref=? WHERE node_id=1", h.jobs[0].Op)
	h.must(h.collectDeployments(h.ctx))
	if h.int("SELECT COUNT(*) FROM engine_operation") != 9 || h.int("SELECT COUNT(*) FROM engine_operation_node") != 45 || h.int("SELECT COUNT(*) FROM engine_operation_command") != 45 || h.int("SELECT COUNT(*) FROM engine_usage_binding") != 11 || h.int("SELECT COUNT(*) FROM meter_stream") != 22 {
		t.Fatal("incorrect pruning")
	}
	h.must(h.SetDeploymentCleanup(h.ctx, false))
	h.loadDeploymentSetting("lab")
	h.exec("UPDATE node_port_reservation SET resource_ref=NULL WHERE node_id=1")
	h.must(h.collectDeployments(h.ctx))
	h.preview(1)
	h.must(h.SetDeploymentCleanup(h.ctx, true))
	h.loadDeploymentSetting("lab")
	h.must(h.collectDeployments(h.ctx))
	if h.int("SELECT COUNT(*) FROM engine_operation") != 8 || h.int("SELECT min(rev) FROM engine_operation") != 4 {
		t.Fatal("resume")
	}
	before := h.int("SELECT in_flow+out_flow FROM forward_chain")
	for _, p := range h.packets {
		h.send(p)
	}
	if before == 0 || h.int("SELECT in_flow+out_flow FROM forward_chain") != before {
		t.Fatal("replay changed billing")
	}
	h.edit()
	h.preview(1)
}

// The same relay can host both the newly selected and a standby path.
// They share one deployment but must not overwrite each other's intent.
func TestDeploymentHistoryPathClose(t *testing.T) {
	x := site(t, "deployment_path")
	o := wire.Owner{OwnerKind: "chain", OwnerID: 42}
	obj := wire.Object{Site: wire.Site{InstallationID: "lab", NodeID: 2, InstanceID: "relay"}, Engine: "nftables", ResourceID: "first", Generation: 3, Role: "relay", Protocol: "tcp+udp", Address: "192.0.2.1", Port: 12001, Token: "1/2"}
	old := wire.Scope{Owner: o, Object: obj, ConfigDigest: "prior", PolicyEpoch: 5, MemberDigest: "standby", PathRev: 3}
	active := old
	active.Object.Port++
	active.Object.ResourceID = "second"
	active.MemberDigest, active.PathRev = "repointed", 4
	pub := &publication{Op: "resume-42", Previous: []permission.Target{{Scope: old}, {Scope: active}}}
	register := func(plan control.Plan) wire.Root {
		var root wire.Root
		if err := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
			var e error
			root, e = control.BeginIntent(x.ctx, tx, plan, millis())
			return e
		}); err != nil {
			t.Fatal(err)
		}
		return root
	}
	parent := register(deploymentPlan(pub, "resume", o, true))
	bind := func(s wire.Scope, op, action string) wire.ResourceCommand {
		c := wire.ResourceCommand{Scope: s}
		if action != "retire" {
			c.HoldID = op
		}
		c.Sign(op, action, action)
		if err := control.BindCommand(x.ctx, x.DB, &c); err != nil || !c.Valid() || !c.Step.Bound() {
			t.Fatal(action, err)
		}
		return c
	}
	var seen decision.AppliedSteps
	for _, action := range []string{"hold", "release", "retire"} {
		for _, s := range []wire.Scope{old, active} {
			c := bind(s, "close-"+pub.Op, action)
			if c.Step.Root != parent || c.Step.OpID != control.CloseID(s, pub.Op) {
				t.Fatal("misbound child")
			}
			if err := seen.Remember(wire.Applied{Scope: s, Step: c.Step, Result: "DONE"}); err != nil {
				t.Fatal(action, err)
			}
			retry := bind(s, "close-"+pub.Op, action)
			if _, found, e := seen.Find(s, retry.Step); e != nil || !found {
				t.Fatal("lost result", action, e)
			}
		}
	}
	// Original registrations keep their exact identities, with no fallback
	// for a mismatched payload or an already bound step.
	id := "legacy"
	op := "close-" + id
	prev := register(control.Plan{ID: id, Purpose: "resume", Digest: wire.Fingerprint("legacy", id), Owner: o, Members: []control.Member{control.Allow(active, op, "hold")}})
	got := bind(active, op, "hold")
	if got.Step.Root != prev || got.Step.OpID != op {
		t.Fatal("changed original registration")
	}
	changed := active
	changed.MemberDigest = "changed"
	invalid := wire.ResourceCommand{Scope: changed, HoldID: op}
	invalid.Sign(op, "hold", "hold")
	if control.BindCommand(x.ctx, x.DB, &invalid) == nil {
		t.Fatal("accepted another path")
	}
	stale := wire.ResourceCommand{Scope: active, HoldID: "close-" + pub.Op}
	stale.Sign(stale.HoldID, "hold", "hold")
	stale.Step = stale.Step.Bind(parent, active, stale.Payload())
	if control.BindCommand(x.ctx, x.DB, &stale) == nil {
		t.Fatal("changed bound operation")
	}
}
