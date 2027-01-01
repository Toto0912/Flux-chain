//go:build dbtest

package permission

import (
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The probe can keep its original path when the exit on the same machine
// has moved. Neither a stale receipt nor the first reply completes rollback.
func TestRepairWaitsForBothPaths(t *testing.T) {
	l := fixture(t)
	for _, first := range []int{0, 1} {
		func() {
			tx, err := l.db.BeginTx(l.ctx, nil)
			l.ok(err)
			defer tx.Rollback()
			q := func(query string, args ...any) { t.Helper(); _, e := tx.ExecContext(l.ctx, query, args...); l.ok(e) }
			at := l.at.Load()
			o := wire.Owner{OwnerKind: "chain", OwnerID: 72001}
			pair := wire.KernelPair{Digest: "plan", Items: [2]wire.KernelRef{{ResourceID: "out-tcp", Token: 1}, {ResourceID: "out-udp", Token: 2}}}
			exit := wire.Scope{Owner: o, PolicyEpoch: 7, PathRev: 4, MemberDigest: "selected", ConfigDigest: (wire.Bundle{Kernel: &pair}).Digest(),
				Object: wire.Object{Engine: "nftables", Site: site(72), Generation: 3, Role: "exit", ResourceID: "out-tcp", Protocol: "tcp+udp", Port: 12345, Token: pair.Token(), Address: "192.0.2.1"}}
			probe := exit
			probe.PathRev, probe.ConfigDigest, probe.MemberDigest = 3, "probe", "previous"
			probe.Object.Role, probe.Object.Engine, probe.Object.Protocol, probe.Object.Port, probe.Object.ResourceID, probe.Object.Token = "probe", "gost", "udp", 12346, "udp-probe", ""
			op := wire.ID()
			plan := control.Plan{ID: op, Owner: o, Purpose: "edit", Digest: wire.Fingerprint("rejected", o)}
			for _, s := range []wire.Scope{exit, probe} {
				plan.Members = append(plan.Members, control.Allow(s, control.RestoreID(s, op), wire.Autonomous))
			}
			root, err := control.BeginIntent(l.ctx, tx, plan, at)
			l.ok(err)
			q("INSERT INTO engine_operation(op_id,owner_kind,owner_id,rev,policy_epoch,operation_kind,phase,failure_category) VALUES(?,'chain',?,5,8,'edit','BLOCKED','REAUTHORIZE')", op, o.OwnerID)
			for i, proto := range []string{"tcp", "udp"} {
				q("INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,generation,policy_epoch,token,role,protocol,port,state)VALUES(?,?,'chain',?,3,7,?,'exit',?,12345,'active')", exit.Object.Site.NodeID, pair.Items[i].ResourceID, o.OwnerID, pair.Items[i].Token, proto)
			}
			var seen decision.AppliedSteps
			var acks []wire.Applied
			for _, s := range []wire.Scope{exit, probe} {
				s.PolicyEpoch = 9
				id, e := control.RegisteredRecovery(l.ctx, tx, s, op, true)
				l.ok(e)
				target := Target{Scope: s, Mode: wire.Autonomous, ModeEpoch: 1, UserID: 12, OpID: id, Purpose: "current"}
				if !target.Valid() {
					t.Fatal("invalid target", target)
				}
				step := wire.NewStep(id, wire.IntentID(id, s), "renew", wire.Autonomous, s, 3, s).Bind(root, s, s)
				a := wire.Applied{Step: step, Scope: s, Result: "APPLIED", AppliedRev: 3, AppliedUntil: at + 60000}
				if s.Object.Engine == "nftables" {
					a.Details = &wire.ResourceProof{Kernel: &wire.KernelRead{Pair: pair, LeaseUntil: a.AppliedUntil, ObservedAt: at}}
				}
				l.ok(seen.Remember(a))
				l.ok(seen.Remember(a))
				acks = append(acks, a)
				stale := a
				stale.Scope.PolicyEpoch--
				q(`INSERT INTO resource_authority(scope_key,node_id,instance_id,owner_kind,owner_id,user_id,resource_id,generation,policy_epoch,path_rev,member_digest,purpose,mode_epoch,authority_rev,goal,planned_until,applied_rev,applied_until,verified_at,receipt)
 VALUES(?,?,?,'chain',?,12,?,3,9,?,?,'current',1,3,?,?,3,?,?,?)`, Key(s), s.Object.Site.NodeID, s.Object.Site.InstanceID, o.OwnerID, s.Object.ResourceID, s.PathRev, s.MemberDigest, jsonText(target), a.AppliedUntil, a.AppliedUntil, at, jsonText(stale))
			}
			for i, index := range []int{first, 1 - first} {
				ack := acks[index]
				q("UPDATE resource_authority SET receipt=? WHERE scope_key=?", jsonText(ack), Key(ack.Scope))
				l.ok(kernelAck(l.ctx, tx, ack, at))
				r, err := store.One(l.ctx, tx, "SELECT phase FROM engine_operation WHERE op_id=?", op)
				l.ok(err)
				if r.S("phase") != []string{"BLOCKED", "FAILED"}[i] {
					t.Fatalf("first=%d step=%d phase=%s", first, i, r.S("phase"))
				}
			}
		}()
	}
}
