package httpapi

import (
	"context"
	"database/sql"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const maxCreateAttempts = 3 // total per submit, including both ends of a tunnel

// A retry is another normal create with a fresh request ID and operation.
// Keep the caller's original digest (including "auto") and leave its request
// queryable. No RPC is made inside the cleanup/registration transaction.
func (c *Call) replaceBusyPort(ctx context.Context, v *declinedForward) (deployment, bool) {
	if c.Ctx.Err() != nil || ctx.Err() != nil || c.creation == nil {
		return deployment{}, false
	}
	target, err := forwardInput(c.Body, nil)
	if err != nil || (v.refusal.Role != "exit" && (v.refusal.Role != "entry" || target.I("in_port") != 0)) {
		return deployment{}, false
	}
	next := *c
	next.Ctx = ctx
	next.creation = &createRequest{kind: c.creation.kind, request: wire.ID()}
	next.identifyCreate(target)
	if next.creation.digest != c.creation.digest {
		return deployment{}, false
	}
	target["user_id"] = c.Actor.ID
	d, result := next.registerGost("create", "", nil, target, v)
	if result.Code != 0 || d.Token == "" {
		return deployment{}, false
	}
	c.reasons.Delete(v.previous.id())
	c.portHints.remember(v.refusal.busy, time.Now())
	return d, true
}

func (c *Call) creationExclusions(s forwardSpec, manual *createResult, previous *declinedForward) (occupied, error) {
	avoid := c.avoidBinds(s)
	if manual != nil {
		if s.Grant.I("id") != manual.Grant || s.Tunnel.I("id") != manual.Tunnel {
			return nil, store.ErrConflict
		}
		// Recheck only this refusal, without releasing a panel reservation.
		if r := manual.Refusal; r != nil && r.Failure.Valid() && r.Failure.Code == wire.AddressInUse {
			n := s.Entry
			if r.Role == "exit" {
				n = s.Exit
			}
			delete(avoid[n.I("id")], int64(r.Port))
		}
	}
	if previous != nil {
		if !previous.sameTarget(s) {
			return nil, store.ErrConflict
		}
		k := previous.refusal.busy
		avoid.add(k.site.NodeID, k.port)
	}
	return avoid, nil
}

func (v *declinedForward) sameTarget(s forwardSpec) bool {
	prev := v.previous.Next
	if prev.Grant.I("id") != s.Grant.I("id") {
		return false
	}
	for _, k := range []string{"id", "in_node_id", "out_node_id", "type", "protocol", "tcp_listen_addr", "udp_listen_addr", "out_ip", "interface_name"} {
		if prev.Tunnel.S(k) != s.Tunnel.S(k) {
			return false
		}
	}
	return true
}

func (v *declinedForward) sameSites(plan *publication) bool {
	before := v.previous.Plan.Members
	if len(before) != len(plan.Members) {
		return false
	}
	for i, m := range before {
		prev, next := m.Target.Scope.Object, plan.Members[i].Target.Scope.Object
		if prev.Site != next.Site || prev.Role != next.Role {
			return false
		}
	}
	return true
}

// A manual retry consumes just this terminal rejection. A copied tab cannot
// consume it again under a different ID. A retransmission of the new ID has
// already been handled by claimCreate before this point.
func (c *Call) claimCleared(tx *sql.Tx) (*createResult, error) {
	prior := createRequest{kind: "forward-create", request: c.Body.S("retryOf")}
	if !createID.MatchString(prior.request) || prior.request == c.creation.request {
		return nil, store.ErrConflict
	}
	first, err := prior.lookup(c, tx)
	if err != nil || first.S("digest") != c.creation.digest {
		return nil, store.ErrConflict
	}
	row, saved, err := prior.resolve(c, tx, first)
	if err != nil || saved.Kernel || row.S("stage") != "listen-rejected" {
		return nil, store.ErrConflict
	}
	present, err := exists(c.Ctx, tx, "SELECT 1 FROM forward WHERE id=?", row.I("result_id"))
	if err != nil {
		return nil, err
	}
	if present {
		return nil, store.ErrConflict
	}
	if saved.RetriedAs != "" {
		// A different request already claimed this rejection. Do not infer
		// its outcome or disclose its ID. Roll back the losing reservation.
		visible, err := saved.visible(c, tx)
		if err != nil {
			return nil, err
		}
		if visible && saved.Tunnel > 0 && createID.MatchString(saved.RetriedAs) && saved.RetriedAs != c.creation.request {
			result := Reply(409, "该行已在其他页面发起重试，请核对转发列表。", Row{
				"phase": "RETRIED_ELSEWHERE", "requestId": c.creation.request, "retryOf": prior.request,
			})
			c.creation.replay = &result
		}
		return nil, store.ErrConflict
	}
	err = store.RequireOne(c.Ctx, tx, `UPDATE operation_request SET detail=JSON_SET(detail,'$.retriedAs',?),updated_at=?
 WHERE actor_id=? AND kind='forward-create' AND request_id=? AND stage='listen-rejected'`,
		c.creation.request, millis(), c.Actor.ID, row.S("request_id"))
	return &saved, err
}
