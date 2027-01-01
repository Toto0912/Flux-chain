package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// An administrator can document a loss after checking the original evidence.
// This operation never accepts a numeric reading and never clears the debt.
func markUnrecoverable(c *Call) Result {
	key, stamp := c.Body.S("streamKey"), c.Body.S("stamp")
	reason := strings.TrimSpace(c.Body.S("reason"))
	if key == "" || stamp == "" || reason == "" || len([]rune(reason)) > 500 {
		return Reply(-1, "请核对原始凭据并填写无法还原的依据", nil)
	}
	return c.local(func(tx *sql.Tx) error {
		r, e := store.One(c.Ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? AND state='gap'", key)
		if e != nil {
			return e
		}
		g, e := billing.ReadGap(r)
		if e != nil {
			return e
		}
		if g.Detail.Permanent && g.Detail.Reason == reason && g.VerifiedBy == c.Actor.ID {
			return nil
		}
		if g.Detail.Permanent || wire.Fingerprint("review-gap", g) != stamp {
			return store.ErrConflict
		}
		var m wire.Meter
		if wire.Strict([]byte(r.S("identity_json")), &m) != nil || !m.Valid() {
			return wire.ErrInvalid
		}
		at := millis()
		g.Detail.Permanent = true
		g.Detail.Reason = reason
		if e = billing.ReportGap(c.Ctx, tx, m, g.Detail, at); e != nil {
			return e
		}
		g.VerifiedBy = c.Actor.ID
		g.VerifiedAt = at
		b, e := json.Marshal(g)
		if e != nil {
			return e
		}
		return store.RequireOne(c.Ctx, tx, "UPDATE meter_stream SET gap=? WHERE stream_key=? AND state='gap'", string(b), key)
	})
}
func listGaps(c *Call) Result {
	rows, e := c.Rows(`SELECT m.*` + subjectNames + ` FROM meter_stream m` + subjectTables + ` WHERE m.state='gap' ORDER BY m.updated_at DESC,m.stream_key`)
	if e != nil {
		return Failure(e)
	}
	hosts := map[string]Row{}
	if len(rows) > 0 {
		claims, err := c.Rows(`SELECT o.*,u.user AS account FROM operation_request o LEFT JOIN user u ON u.id=o.actor_id WHERE o.kind='retire-gost' AND o.stage IN ('awaiting-gap','completed') AND JSON_LENGTH(o.detail,'$.gaps')>0 ORDER BY o.updated_at`)
		if err != nil {
			return Failure(err)
		}
		for _, claim := range claims {
			evidence, err := billing.ReadHostRetirement(claim)
			if err != nil {
				return Failure(err)
			}
			for key, stamp := range evidence.Gaps {
				hosts[key] = Row{"reason": evidence.Reason, "actor": claim.S("account"), "at": evidence.At, "stage": claim.S("stage"), "gapAt": stamp}
			}
		}
	}
	var out = []Row{}
	for _, r := range rows {
		g, e := billing.ReadGap(r)
		if e != nil {
			return Failure(e)
		}
		message := "计量缺口，待核实"
		if g.Detail.Permanent {
			message = billing.PermanentGap
		}
		host := hosts[r.S("stream_key")]
		if host != nil && host.I("gapAt") != g.At {
			host = nil
		}
		out = append(out, Row{"userName": r.S("account"), "nodeName": r.S("node_name"), "tunnelName": r.S("tunnel_name"), "name": r.S("rule_name"), "host": host, "engine": r.S("engine"), "meterEpoch": r.I("meter_epoch"), "streamKey": r.S("stream_key"), "stamp": wire.Fingerprint("review-gap", g), "nodeId": r.I("node_id"), "ownerId": r.I("owner_id"), "kind": r.S("owner_kind"), "userId": r.I("user_id"), "status": message, "released": r.S("cleanup_proof") != "", "evidence": g})
	}
	return OK(out)
}
func retirement(ctx context.Context, db store.Queryer, t permission.Target, op string) (wire.ResourceCommand, error) {
	c := wire.ResourceCommand{Scope: t.Scope, Origin: t.Origin}
	// The original instance has returned. Do not synthesize an empty
	// stream from a registration when it must produce original evidence.
	reappeared := false
	if t.Scope.Object.Engine == "gost" && t.Scope.Owner.OwnerKind == "forward" && len(t.Meters) > 0 {
		var err error
		reappeared, err = exists(ctx, db, "SELECT 1 FROM operation_request WHERE kind='retire-gost' AND stage='invalidated' AND result_id=? AND JSON_EXTRACT(detail,'$.nodeId')=?", t.Scope.Owner.OwnerID, t.Scope.Object.Site.NodeID)
		if err != nil {
			return c, err
		}
		if reappeared {
			c.Origin = nil
			op = control.ReturnedID(op)
		}
	}
	for _, m := range t.Meters {
		r, e := store.One(ctx, db, "SELECT * FROM meter_stream WHERE stream_key=?", m.Stream.Key())
		if e != nil {
			return c, e
		}
		if r.S("state") != "gap" {
			continue
		}
		g, e := billing.ReadGap(r)
		if e == nil && reappeared && g.MissingTerminal && g.Detail.Stream == m.Stream && g.Detail.BindingID == m.BindingID {
			continue
		}
		if e != nil || !g.Detail.Permanent || g.Detail.Stream != m.Stream || g.Detail.BindingID != m.BindingID {
			return c, billing.ErrGap
		}
		c.Gaps = append(c.Gaps, g.Detail)
	}
	if len(c.Gaps) > 0 {
		denied, e := permission.Confirmed(ctx, db, []permission.Target{t}, millis(), true)
		if e != nil {
			return c, e
		}
		if !denied {
			return c, wire.ErrRestricted
		}
	}
	c.Sign(op, "retire", "retire")
	return c, nil
}
func confirmRelease(ctx context.Context, tx *sql.Tx, t permission.Target, c wire.ResourceCommand, reply wire.Applied) error {
	if len(c.Gaps) == 0 {
		return nil
	}
	if reply.Details == nil || len(reply.Details.Released) != len(c.Gaps) {
		return wire.ErrReconcile
	}
	o := t.Scope.Object
	n, e := store.Scalar(ctx, tx, "SELECT count(*) FROM node_port_reservation WHERE node_id=? AND port=? AND (owner_kind<>? OR owner_id<>?)", o.Site.NodeID, o.Port, t.Scope.Owner.OwnerKind, t.Scope.Owner.OwnerID)
	if e != nil {
		return e
	}
	if n > 0 {
		return wire.ErrConflict
	}
	for _, g := range c.Gaps {
		done := false
		for _, p := range reply.Details.Released {
			if p.StepID != c.Step.CommandID || p.Stream != g.Stream {
				continue
			}
			for _, m := range t.Meters {
				if m.Stream != p.Stream {
					continue
				}
				if e = billing.ReleasePhysical(ctx, tx, m, p); e != nil {
					return e
				}
				done = true
			}
		}
		if !done {
			return wire.ErrReconcile
		}
	}
	return nil
}
