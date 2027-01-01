//go:build dbtest

package permission

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The panel may reach the end of its sweep before the node, or vice
// versa. A new generation must never have to wait for either timer.
func TestPermissionDBReactivationOrder(t *testing.T) {
	for i, order := range []string{"neither", "node-first", "panel-first", "both", "expired", "paused"} {
		t.Run(order, func(t *testing.T) {
			l := fixture(t)
			node := int64(873 + i)
			old := l.newRule(node)
			o := old.Scope.Owner
			// The shared fixture can have due renewals from other owners.
			issued := func() []wire.Authority {
				var out []wire.Authority
				for _, item := range l.actions {
					if item.Scope.Owner == o {
						out = append(out, item)
					}
				}
				return out
			}
			l.publish(old)
			l.tick(false)
			l.retiredForSweep(old)
			denied := l.stop[old.Scope.Key()]
			if denied <= 0 {
				t.Fatal("missing original stop")
			}
			if order == "node-first" || order == "both" {
				denied = 0
			}
			if order == "panel-first" || order == "both" {
				p := &persistentPeer{}
				c := p.boot(l, old)
				queried := false
				c.Reclaim = func(ctx context.Context, sid string, q wire.ReclaimAuthority) (wire.ReclaimReceipt, error) {
					z, err := p.exchange(ctx, sid, q)
					if slices.Contains(q.CheckOwners, o) {
						queried = true
						if denied > 0 {
							z.ReleasedOwners = nil
						}
					}
					return z, err
				}
				for j := 0; j < 7; j++ {
					l.at.Add(60000)
					l.ok(c.round(l.ctx))
				}
				if !queried {
					t.Fatal("no release check")
				}
				want := int64(1)
				if order == "both" {
					want = 0
				}
				l.eq(want, "SELECT COUNT(*) FROM node_authority_sync WHERE node_id=? AND scope_kind='forward' AND scope_id=?", node, o.OwnerID)
			}
			l.tick(false)
			if len(issued()) != 1 {
				t.Fatal("automatic restart during pause")
			}

			next := old
			next.Meters = slices.Clone(old.Meters)
			next.Scope.Object.Generation++
			next.Meters[0].Generation = next.Scope.Object.Generation
			next.Meters[0].Stream.StreamID = wire.ID()
			next.Meters[0].BindingID = wire.ID()
			next.Purpose, next.Mode, next.OpID = "candidate", wire.Candidate, wire.ID()
			next.ActivationUntil = l.at.Load() + 90000
			l.exec("UPDATE forward SET status=-3 WHERE id=?", o.OwnerID)
			l.tx(func(tx *sql.Tx) error {
				epoch, e := Intent(l.ctx, tx, o, Enabled, "approve-resume", l.at.Load())
				if e != nil {
					return e
				}
				next.Scope.PolicyEpoch = epoch
				if e = billing.Register(l.ctx, tx, next.Meters[0], next.Price, l.at.Load()); e != nil {
					return e
				}
				plan := control.Plan{ID: next.OpID, Owner: o, Digest: wire.Fingerprint("new-generation", next.Scope), Purpose: "deploy", Members: []control.Member{control.Allow(next.Scope, next.OpID, wire.Candidate, wire.Autonomous)}}
				if _, e = control.BeginIntent(l.ctx, tx, plan, l.at.Load()); e != nil {
					return e
				}
				return Publish(l.ctx, tx, []Target{next}, "activation", l.at.Load())
			})
			if order != "both" {
				l.tick(false)
				if len(issued()) != 1 {
					t.Fatal("sent a grant before a stop receipt")
				}
				// Lose one stop ACK. The restarted runner must retry the
				// exact registered restriction before issuing a candidate.
				original := l.run.Restrict
				var lost wire.Restriction
				l.run.Restrict = func(ctx context.Context, sid string, b wire.RestrictAuthority) (wire.AuthorityReceipt, error) {
					z, err := original(ctx, sid, b)
					lost = b.Items[0]
					z.Items[0].Proof = ""
					return z, err
				}
				l.tick(true)
				if lost.Scope != next.Scope || !lost.Valid() || lost.DenyRev <= denied {
					t.Fatal("wrong restriction", lost)
				}
				l.restart()
				l.at.Add(2000)
				l.tick(false)
				if len(issued()) != 1 {
					t.Fatal("accepted incomplete receipt")
				}
				l.tick(true)
				l.eq(1, "SELECT COUNT(*) FROM resource_step WHERE command_id=? AND state='applied' AND digest=?", lost.Step.CommandID, lost.Step.Digest)
				denied = lost.DenyRev
			}
			// A verified stop cannot authorize a grant if the account
			// expires or the administrator pauses it before activation.
			switch order {
			case "expired":
				l.exec("UPDATE user_tunnel SET exp_time=? WHERE id=?", l.at.Load()-1, next.GrantID)
			case "paused":
				l.intent(next, Paused)
				l.tick(true)
			}
			l.tick(false)
			if order == "expired" || order == "paused" {
				if len(issued()) != 1 {
					t.Fatal("started without approval")
				}
				if order == "expired" {
					l.intent(next, Disabled)
					l.tick(true)
				}
				return
			}
			if len(issued()) != 2 {
				t.Fatal("single resume did not deliver candidate", len(issued()))
			}
			a := issued()[1]
			if a.Scope != next.Scope || a.Permit.DeniedThrough != denied || a.Permit.ReapproveAfter != denied || a.Permit.AuthorityRev <= denied {
				t.Fatalf("incorrect grant after stop %d: %+v", denied, a.Permit)
			}
		})
	}
}

// A lagging generation must retain its stop floor without delaying another
// rule. A previous checkpoint on the same connection proves neither release.
func TestPermissionDBOwnerReleaseEvidence(t *testing.T) {
	l := fixture(t)
	a, b := l.newRule(879), l.newRule(879)
	l.publish(a)
	l.publish(b)
	l.tick(false)
	l.retiredForSweep(a)
	l.retiredForSweep(b)
	p := &persistentPeer{}
	c := p.boot(l, a)
	stale, hold := true, true
	c.Reclaim = func(ctx context.Context, sid string, q wire.ReclaimAuthority) (wire.ReclaimReceipt, error) {
		z, err := p.exchange(ctx, sid, q)
		if err != nil || len(q.CheckOwners) == 0 {
			return z, err
		}
		if stale {
			old := *z.Applied
			old.Commit--
			z.Applied = &old
		} else if hold {
			z.ReleasedOwners = slices.DeleteFunc(slices.Clone(z.ReleasedOwners), func(o wire.Owner) bool { return o == a.Scope.Owner })
		}
		return z, nil
	}
	check := func(x Target, count int64) {
		t.Helper()
		l.eq(count, "SELECT COUNT(*) FROM resource_authority WHERE scope_key=?", Key(x.Scope))
		l.eq(count, "SELECT COUNT(*) FROM node_authority_sync WHERE node_id=879 AND scope_kind='forward' AND scope_id=? AND deny_rev>0", x.Scope.Owner.OwnerID)
	}
	for i := 0; i < 8; i++ {
		err := c.round(l.ctx)
		if stale && errors.Is(err, wire.ErrReconcile) {
			check(a, 1)
			check(b, 1)
			stale = false
			continue
		}
		l.ok(err)
	}
	if stale {
		t.Fatal("did not reject the stale release response")
	}
	check(a, 1)
	check(b, 0)
	// An unchanged hold should not turn the same page into a hot loop.
	l.ok(c.round(l.ctx))
	l.eq(1, "SELECT COUNT(*) FROM authority_reclaim WHERE site_key=? AND reason='awaiting_node' AND next_check=?", c.s.Key(), c.now()+60000)
	hold = false
	for i := 0; i < 4; i++ {
		l.ok(c.round(l.ctx))
	}
	check(a, 0)
}
