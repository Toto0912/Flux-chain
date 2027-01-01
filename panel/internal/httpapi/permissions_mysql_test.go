//go:build dbtest

package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"sync"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

func TestLimiterSync(t *testing.T) {
	x := site(t, "limits")
	id := x.node("entry", "192.0.2.12").I("id")
	tid := x.tunnel("primary", id, 0)
	grant := x.grant(tid)
	fid := x.rule(tid, "web", 13233)
	x.online[id] = false
	b := Row{"name": "extra", "tunnelId": tid, "tunnelName": "primary", "speed": 40, "requestId": wire.ID()}
	one := x.adminAPI("speed-limit/create", b, 1).row()
	if one.I("id") <= 0 || one.I("definitionRev") != 1 || one.I("id") != x.adminAPI("speed-limit/create", b, 1).row().I("id") {
		t.Fatal(one)
	}
	conflict := b.Copy()
	conflict["speed"] = 32
	x.adminAPI("speed-limit/create", conflict, -1)
	if x.int("SELECT COUNT(*) FROM speed_limit") != 1 {
		t.Fatal("duplicate creation")
	}
	b["id"] = one.I("id")
	speed := b.I("id")
	x.online[id] = true
	x.adminAPI("speed-limit/update", Row{"id": speed, "retry": true}, 0)
	x.online[id] = false
	b["speed"] = 8
	pending := x.adminAPI("speed-limit/update", rateEdit(speed, tid, 40, 8), 1).row()
	if pending.I("definitionRev") != 2 || pending.I("appliedRev") != 1 {
		t.Fatal(pending)
	}
	x.online[id] = true
	i, _ := x.info(id)
	if e := x.ackLimiter(x.ctx, id, speed, 1, 40, i.ID); e == nil {
		t.Fatal("accepted stale ACK")
	}
	if x.int("SELECT status FROM speed_limit WHERE id=?", speed) != 0 {
		t.Fatal("stale rate")
	}
	var calls []string
	missing := false
	x.rpc = func(_ context.Context, node int64, sid, op string, in, out any) error {
		calls = append(calls, op)
		if node != id || sid != i.ID {
			t.Fatal("wrong session")
		}
		if op == "UpdateLimiters" {
			if in.(gost.UpdateLimiterRequest).Data.Limits[0] != "$ 1000000B 1000000B" {
				t.Fatal("incorrect rate")
			}
			if missing {
				return &wire.RemoteError{Kind: "limiterMissing"}
			}
			return errors.New("network lost")
		}
		if op == "UpdateService" {
			for _, v := range in.([]gost.ServiceConfig) {
				if v.Limiter != fmt.Sprint(speed) {
					t.Fatal("missing reference")
				}
			}
		}
		return nil
	}
	v := x.adminAPI("tunnel/user/update", grantEdit(x.uid, grant.I("id"), "speedId", nil, speed), 1).row()
	if fmt.Sprint(calls) != "[UpdateLimiters]" || fmt.Sprint(v["pending"]) != fmt.Sprintf("[%d]", fid) {
		t.Fatal(calls, v)
	}
	missing = true
	v = x.adminAPI("tunnel/user/retry-speed", Row{"expectedUserId": x.uid, "id": grant.I("id"), "ruleIds": []int64{fid}}, 0).row()
	if fmt.Sprint(calls) != "[UpdateLimiters UpdateLimiters AddLimiters UpdateService]" || fmt.Sprint(v["synced"]) != fmt.Sprintf("[%d]", fid) {
		t.Fatal(calls, v)
	}
	if x.int("SELECT COUNT(*) FROM node_authority_sync WHERE scope_kind='reference' AND state<>'idle'") != 0 {
		t.Fatal("retry not settled")
	}
	again := len(calls)
	x.adminAPI("tunnel/user/retry-speed", Row{"expectedUserId": x.uid, "id": grant.I("id"), "ruleIds": []int64{fid}}, 0)
	if again != len(calls) {
		t.Fatal("duplicate update")
	}
	t.Logf("REG-T02 REG-T03 stale ACK rejected. Missing definition then reference %v", calls)
}
func TestInventory100(t *testing.T) {
	for _, engine := range []string{"gost", "nftables"} {
		t.Run(engine, func(t *testing.T) {
			x := site(t, "inventory_"+engine)
			node := x.node("entry", "192.0.2.11").I("id")
			tid := x.tunnel("front", node, 0)
			info, _ := x.info(node)
			site := wire.Site{InstallationID: "lab", InstanceID: "n1", NodeID: node}
			x.permissions.Connected = func(n int64) (wire.Site, string, bool) { return site, info.ID, n == node }
			x.permissions.Enabled = func() bool { return true }
			x.inspectNFT = nil
			x.chainInventory = nil
			ev := wire.Evidence{Site: site, BootID: "boot", ModeEpoch: 1, Page: wire.Part{BatchID: "one", Part: 1, Parts: 1, SyncRev: 1, Full: true, Complete: true}}
			inv := wire.Inventory{Instance: "n1", Authority: &ev}
			var mu sync.Mutex
			var sent []string
			initial := true
			var repaired wire.Observation
			var kernel wire.KernelPair
			x.rpc = func(ctx context.Context, n int64, sid, method string, in, out any) error {
				mu.Lock()
				defer mu.Unlock()
				if sid != info.ID || n != node {
					return wire.ErrReconcile
				}
				if method == "UpdateLimiters" {
					data := in.(gost.UpdateLimiterRequest).Data
					if data.Limits[0] != "$ 1000000B 1000000B" {
						return wire.ErrInvalid
					}
					sent = append(sent, method+"/"+data.Name)
					return nil
				}
				if method != "SyncAuthority" {
					t.Errorf("extra action %s", method)
					return wire.ErrInvalid
				}
				r := in.(wire.SyncAuthority)
				res := wire.AuthorityReceipt{Site: site, Complete: true, BatchID: r.Page.BatchID, SyncRev: r.Page.SyncRev}
				for _, v := range r.Items {
					end, e := v.Permit.Deadline(v.Scope, *r.Wallet)
					if e != nil {
						return e
					}
					a := wire.Applied{Scope: v.Scope, Step: v.Step, AppliedUntil: end, AppliedRev: v.Permit.AuthorityRev, Result: "APPLIED", Proof: "bound"}
					if v.Scope.Object.Engine == "nftables" {
						if !kernel.Matches(v.Scope) {
							return wire.ErrConflict
						}
						a.Details = &wire.ResourceProof{Kernel: &wire.KernelRead{Pair: kernel, ObservedAt: v.Permit.IssuedAt, LeaseUntil: min(end, v.Permit.IssuedAt+120000)}}
					}
					res.Items = append(res.Items, a)
					if initial {
						obs := wire.Observation{Scope: v.Scope, BootID: ev.BootID, Step: &a.Step, AppliedRev: a.AppliedRev, AppliedUntil: end, Available: true, ActualDigest: v.Scope.ConfigDigest, At: millis()}
						if v.Scope.Owner.OwnerID == 100 {
							obs.Available = false
							obs.Reason = "missing"
						}
						ev.Items = append(ev.Items, obs)
					} else {
						if v.Scope.Owner.OwnerID != 100 || v.Scope.Object.Engine != engine {
							t.Errorf("unexpected repair %+v", v.Scope)
						}
						repaired = wire.Observation{Scope: v.Scope, BootID: ev.BootID, Step: &a.Step, AppliedRev: a.AppliedRev, AppliedUntil: end, Available: true, ActualDigest: v.Scope.ConfigDigest, At: millis()}
						sent = append(sent, fmt.Sprintf("repair/%d/%s", v.Scope.Owner.OwnerID, v.Scope.Object.Engine))
					}
				}
				return wire.Convert(res, out)
			}
			now := millis()
			must := func(e error) {
				t.Helper()
				if e != nil {
					t.Fatal(e)
				}
			}
			for num := int64(1); num <= 100; num++ {
				kind := "gost"
				if num == 100 {
					kind = engine
				}
				var speed any
				if num == 98 || num == 99 {
					speed = num
					x.exec("INSERT INTO speed_limit(id,name,speed,tunnel_id,tunnel_name,status,created_time,updated_time) VALUES(?,?,8,?,'front',1,1,1)", num, fmt.Sprint("l", num), tid)
					x.exec("INSERT INTO limiter_sync(speed_id,node_id,definition_rev,applied_rev,rate_mbps,session_id) VALUES(?,?,2,2,8,?)", num, node, info.ID)
					cfg := limitConfig(num, 40)
					if num == 98 {
						// Same 8 Mbps setting with the former rounded wire value.
						// A matching definition revision must not hide this drift.
						cfg.Limits = []string{"$ 1.0MB 1.0MB"}
					}
					inv.Limiters = append(inv.Limiters, &cfg)
				}
				must(x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
					uid, e := billing.CreateSubject(x.ctx, tx, Row{"user": fmt.Sprint("user-", num), "pwd": "fixture", "flow": 9, "role_id": 1, "flow_reset_time": 0, "status": 1, "exp_time": now + 10*billing.Day, "num": 4, "created_time": now}, now)
					if e != nil {
						return e
					}
					gid, e := billing.CreateSubject(x.ctx, tx, Row{"user_id": uid, "tunnel_id": tid, "speed_id": speed, "flow": 10, "status": 1, "num": 4, "exp_time": now + 10*billing.Day, "flow_reset_time": 0}, now)
					if e != nil {
						return e
					}
					fid, e := store.InsertRule(x.ctx, tx, "forward", Row{"user_id": uid, "tunnel_id": tid, "user_name": "test", "name": fmt.Sprint("fixture", num), "in_port": 15000 + num, "remote_addr": "10.17.0.7:443", "created_time": now, "updated_time": now, "status": 1, "confirmed_rev": 1, "desired_rev": 1, "forward_engine": kind, "effective_engine": kind}, now)
					if e != nil {
						return e
					}
					o := wire.Owner{OwnerKind: "forward", OwnerID: fid}
					epoch, e := permission.Intent(x.ctx, tx, o, permission.Enabled, "new", now)
					if e != nil {
						return e
					}
					base := fmt.Sprintf("%d_%d_%d", fid, uid, gid)
					if kind == "gost" && num != 100 {
						for _, suffix := range []string{"_tcp", "_udp"} {
							inv.Services = append(inv.Services, &gost.ServiceConfig{Name: base + suffix, Limiter: store.String(speed), Status: &gost.ServiceStatus{State: "running"}})
						}
					}
					obj := wire.Object{Site: site, Engine: kind, ResourceID: base + "_tcp", Generation: 1, Role: "entry", Protocol: "tcp", Address: "::", Port: 15000 + int(num)}
					m := wire.Meter{Owner: o, Stream: wire.StreamKey{Site: site, StreamID: wire.ID(), MeterEpoch: 1}, BindingID: wire.ID(), UserID: uid, GrantID: gid, TunnelID: tid, Engine: kind, Generation: 1, ServiceName: obj.ResourceID, ResourceID: obj.ResourceID, OriginRef: "first", MeterBasis: "gost_payload"}
					if kind == "nftables" {
						kernel = wire.KernelPair{Digest: "plan", Items: [2]wire.KernelRef{{ResourceID: base + "_tcp", Token: 1}, {ResourceID: base + "_udp", Token: 2}}}
						obj.Token = kernel.Token()
						obj.Protocol = "tcp+udp"
						for j, r := range kernel.Items {
							_, err := tx.ExecContext(x.ctx, "INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,generation,policy_epoch,token,role,protocol,port,state,binding_id,meter_epoch)VALUES(?,?,'forward',?,1,?,?,'entry',?,?,'prepared',?,1)", node, r.ResourceID, fid, epoch, r.Token, []string{"tcp", "udp"}[j], obj.Port, m.BindingID)
							if err != nil {
								return err
							}
						}
						m.MeterBasis = "nft_ip_bytes"
					}
					p := wire.Price{PricingRev: 1, Ratio: "1.2", FlowMode: 2}
					if e = billing.Register(x.ctx, tx, m, p, now); e != nil {
						return e
					}
					target := permission.Target{LimitName: store.String(speed), Scope: wire.Scope{Owner: o, Object: obj, PolicyEpoch: epoch, PathRev: 1, MemberDigest: "path", ConfigDigest: "cfg"}, Mode: wire.Autonomous, ModeEpoch: 1, Purpose: "current", OpID: wire.ID(), Meters: []wire.Meter{m}, Price: p, UserID: uid, GrantID: gid, TunnelID: tid}
					if kind == "nftables" {
						m.Stream.StreamID = wire.ID()
						m.ServiceName = base + "_udp"
						m.ResourceID = m.ServiceName
						if e = billing.Register(x.ctx, tx, m, p, now); e != nil {
							return e
						}
						target.Scope.ConfigDigest = (wire.Bundle{Kernel: &kernel}).Digest()
						target.Meters = append(target.Meters, m)
					}
					if _, e := control.BeginIntent(x.ctx, tx, control.Plan{ID: target.OpID, Owner: target.Scope.Owner, Digest: wire.Fingerprint("fixture", target), Purpose: "initial", Members: []control.Member{control.Allow(target.Scope, target.OpID, wire.Autonomous, wire.Online)}}, now); e != nil {
						return e
					}
					return permission.Publish(x.ctx, tx, []permission.Target{target}, "create", now)
				}))
			}
			tick := func() { must(x.permissions.Tick(x.ctx, false)); x.permissions.Wait() }
			tick()
			tick()
			if len(ev.Items) != 100 {
				t.Fatal("baseline", len(ev.Items))
			}
			// Baseline entries were approved with their exact limiter references.
			// Only now does the supplied inventory report two stale definitions.
			if engine == "nftables" && x.int("SELECT COUNT(*) FROM engine_resource WHERE state='active' AND lease_until>0") != 2 {
				t.Fatal("missing kernel lease acknowledgement")
			}
			if len(sent) != 0 {
				t.Fatal("actions before observed drift", sent)
			}
			initial = false
			for round := 0; round < 3; round++ {
				if round == 1 {
					// Redelivering the missing port report after it was repaired
					// must request current inventory without another command.
					if err := x.inventory(x.ctx, info, inv); !errors.Is(err, wire.ErrReconcile) {
						t.Fatalf("old inventory after repair: %v", err)
					}
					tick()
					if len(sent) != 3 || repaired.AppliedRev <= 1 {
						t.Fatal(sent, repaired)
					}
					for k, ob := range ev.Items {
						if ob.Scope.Owner.OwnerID == 100 {
							ev.Items[k] = repaired
						}
					}
					ev.Page.SyncRev++
					ev.Page.BatchID = "current"
				}
				// The final two passes use the identical, confirmed inventory.
				must(x.inventory(x.ctx, info, inv))
				must(x.retryLimits(x.ctx))
				must(x.retryReferences(x.ctx))
				tick()
				if len(sent) != 3 || sent[2] != "repair/100/"+engine {
					t.Fatal(round, sent)
				}
				if x.int("SELECT COUNT(*) FROM resource_authority WHERE applied_rev=1 AND generation=1") != 99 {
					t.Fatal("unexpected generation")
				}
				if x.int("SELECT COUNT(*) FROM limiter_sync WHERE applied_rev=2") != 2 {
					t.Fatal("unconfirmed limits")
				}
				for _, cfg := range inv.Limiters {
					cfg.Limits = limitConfig(1, 8).Limits
				}
			}
			t.Logf("D01 100 owners, 97 untouched, commands %v. Duplicate list no additional action", sent)
		})
	}
}

func TestHandoffImpact(t *testing.T) {
	x := site(t, "impact")
	id := x.node("entry", "192.0.2.5").I("id")
	a, b := x.tunnel("A", id, 0), x.tunnel("B", id, 0)
	ga, gb := x.grant(a), x.grant(b)
	x.exec("UPDATE tunnel SET traffic_ratio=IF(id=?,0.5,1.5)", a)
	fid := x.rule(a, "example", 13411)
	n := len(x.calls)
	body := Row{"name": "example", "id": fid, "tunnelId": b, "remoteAddr": "203.0.113.9:7777", "inPort": 13415, "preview": true}
	body = x.openEdit(x.user, "forward", body)
	impact := x.member("forward/update", body, 0).row()
	if len(x.calls) != n || impact.S("choice") != "stop" || impact.I("fromGrant") != ga.I("id") || impact.I("toGrant") != gb.I("id") || impact.S("stamp") == "" {
		t.Fatal(impact, x.calls)
	}
	delete(body, "preview")
	body["handoffStamp"] = impact.S("stamp")
	body["impactStamp"] = Row(impact["impact"].(map[string]any)).S("stamp")
	body["changes"].(Row)["inPort"] = 13416
	changed := x.member("forward/update", body, 409).row()
	if changed.S("stamp") == impact.S("stamp") || changed.S("stamp") == "" {
		t.Fatal("changed impact not reconfirmed")
	}
	body["changes"].(Row)["inPort"] = 13415
	x.exec("UPDATE user_tunnel SET status=0 WHERE id=?", gb.I("id"))
	x.member("forward/update", body, -1)
	if n != len(x.calls) || x.int("SELECT in_port FROM forward WHERE id=? AND tunnel_id=? AND status=1", fid, a) != 13411 || x.int("SELECT COUNT(*) FROM forward_operation") > 0 {
		t.Fatal("unauthorized switch")
	}
	t.Log("D01 read only preview, changed port 409 and revoked grant denied, 0 RPCs, A still running", impact)
}

func (x *testSite) reviewed(body Row) Row {
	x.t.Helper()
	sent := x.preparedEdit(x.user, "forward", body)
	if sent.S("handoffStamp") == "" {
		x.t.Fatal("missing handoff preview")
	}
	return sent
}
