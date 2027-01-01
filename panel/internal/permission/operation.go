package permission

import (
	"context"
	"database/sql"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"time"
)

// Execute resolves a trusted, locally constructed draft against the
// original declaration. A received or recovered step goes to Operation.
func (r *Runner) Execute(ctx context.Context, c *wire.ResourceCommand) (wire.Applied, error) {
	if c.Step.Root != (wire.Root{}) {
		return r.Operation(ctx, *c)
	}
	if err := control.BindCommand(ctx, r.DB, c); err != nil {
		return wire.Applied{}, err
	}
	return r.Operation(ctx, *c)
}

func operationReceipt(raw string, c wire.ResourceCommand, answer *wire.Applied) bool {
	return wire.Strict([]byte(raw), answer) == nil && answer.Closed == nil && answer.Scope == c.Scope && answer.Step == c.Step && answer.Result == "DONE" && answer.Proof != "" && answer.AppliedRev == c.Step.TargetRev
}

// Operation fixes the command before transport. A completed step is never
// recreated after a lost HTTP response or restart of the panel.
func (r *Runner) Operation(ctx context.Context, c wire.ResourceCommand) (wire.Applied, error) {
	var result wire.Applied
	if !c.Valid() || !c.Step.Bound() {
		return result, wire.ErrInvalid
	}
	if c.Step.Action != "inspect" {
		e := r.DB.Tx(ctx, func(tx *sql.Tx) error {
			win, err := control.ReadWindow(ctx, tx, c.Scope.Object.Site, true)
			if err != nil {
				return err
			}
			if win.Current.Check(c.Scope, c.Step, r.now()) == wire.ReceiptOnly {
				row, err := store.One(ctx, tx, "SELECT receipt FROM resource_step WHERE command_id=? AND digest=? AND site_key=? AND state='applied'", c.Step.CommandID, c.Step.Digest, c.Scope.Object.Site.Key())
				if err != nil || !operationReceipt(row.S("receipt"), c, &result) {
					return wire.ErrReconcile
				}
				return nil
			}
			if e := recordStep(ctx, tx, c.Scope, c.Step, c, r.now()); e != nil {
				return e
			}
			row, e := store.One(ctx, tx, "SELECT state,receipt FROM resource_step WHERE command_id=?", c.Step.CommandID)
			if e != nil {
				return e
			}
			if row.S("state") == "verify" {
				return wire.ErrReconcile
			}
			if row.S("state") == "superseded" {
				return wire.ErrRestricted
			}
			if row.S("state") == "rejected" && c.Step.Action == "prepare" {
				if wire.Strict([]byte(row.S("receipt")), &result) != nil || !result.RejectedListen(c.Scope, c.Step) {
					return wire.ErrReconcile
				}
				return wire.ErrListen
			}
			if row.S("state") == "planned" {
				return stage(ctx, tx, c)
			}
			if row.S("state") == "applied" {
				if !operationReceipt(row.S("receipt"), c, &result) {
					return wire.ErrConflict
				}
			}
			return nil
		})
		if e != nil || result.Result == "DONE" {
			return result, e
		}
	}
	site := c.Scope.Object.Site
	actual, sid, ok := r.Connected(site.NodeID)
	if !ok || actual != site || sid == "" {
		return result, wire.ErrReconcile
	}
	request, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	switch c.Step.Action {
	case "prepare", "release", "price", "limiter", wire.PrepareMode, wire.CommitMode, wire.ReleaseMode:
		if e := r.Ready(request, site.NodeID, sid, c.Scope.Owner.Key()); e != nil {
			return result, e
		}
	}
	if c.Step.Action != "inspect" {
		u := &use{site: site, items: []wire.Applied{{Scope: c.Scope, Step: c.Step}}}
		leave := r.outgoing.begin(u)
		defer leave()
		if u.intersects(u.hold) {
			return result, wire.ErrReconcile
		}
		w, e := control.ReadWindow(request, r.DB, site, false)
		if e != nil {
			return result, e
		}
		if e = w.Check(c.Scope, c.Step, r.now()); e != nil {
			return result, e
		}
	}
	req := wire.SyncAuthority{Site: site, Operation: &c, Page: wire.Part{BatchID: wire.ID(), Full: true, Complete: true, Part: 1, Parts: 1, SyncRev: c.Step.TargetRev}}
	answer, e := r.Send(request, sid, req)
	if e != nil {
		return result, e
	}
	live, conn, ok := r.Connected(site.NodeID)
	if !ok || live != site || sid != conn || !answer.Complete || answer.Site != site || answer.BatchID != req.Page.BatchID || answer.SyncRev != req.Page.SyncRev || len(answer.Items) != 1 {
		return result, wire.ErrReconcile
	}
	result = answer.Items[0]
	if result.ClosedFor(c.Scope, c.Step) {
		// A synchronous caller still awaiting a success proof needs verification.
		e := r.DB.Tx(ctx, func(tx *sql.Tx) error { _, err := control.NoteClosed(ctx, tx, result, r.now(), true); return err })
		if e != nil {
			return result, e
		}
		return result, wire.ErrReconcile
	}
	if result.Closed != nil || result.Step != c.Step || result.Scope != c.Scope || result.Proof == "" {
		return result, wire.ErrConflict
	}
	if c.Step.Action == "inspect" {
		if result.Result != "OBSERVED" || result.Details == nil {
			return result, wire.ErrReconcile
		}
		return result, nil
	}
	if c.Step.Action == "prepare" && result.Result == "REJECTED" {
		if !result.RejectedListen(c.Scope, c.Step) {
			return result, wire.ErrReconcile
		}
		if err := r.DB.Tx(ctx, func(tx *sql.Tx) error {
			if err := store.RequireOne(ctx, tx, "UPDATE resource_step SET state='rejected',receipt=?,updated_at=? WHERE command_id=? AND digest=? AND state IN ('planned','rejected')", jsonText(result), r.now(), c.Step.CommandID, c.Step.Digest); err != nil {
				return err
			}
			if e := control.Changed(ctx, tx, c.Scope.Object.Site); e != nil {
				return e
			}
			return finishPreparation(ctx, tx, c, result)
		}); err != nil {
			return result, err
		}
		return result, wire.ErrListen
	}
	if c.Mode != nil && (result.Details == nil || result.Details.Mode == nil || *result.Details.Mode != c.Mode.Proof(c.Step.Action)) {
		return result, wire.ErrReconcile
	}
	if result.Result != "DONE" || result.AppliedRev != c.Step.TargetRev {
		return result, wire.ErrReconcile
	}
	e = r.DB.Tx(ctx, func(tx *sql.Tx) error {
		if err := store.RequireOne(ctx, tx, "UPDATE resource_step SET state='applied',receipt=?,updated_at=? WHERE command_id=? AND digest=? AND state IN ('planned','applied') AND (receipt IS NULL OR receipt=?)", jsonText(result), r.now(), c.Step.CommandID, c.Step.Digest, jsonText(result)); err != nil {
			return err
		}
		if e := control.Changed(ctx, tx, c.Scope.Object.Site); e != nil {
			return e
		}
		return finishPreparation(ctx, tx, c, result)
	})
	return result, e
}

func Targets(ctx context.Context, q store.Queryer, o wire.Owner) ([]Target, error) {
	rows, e := resources(ctx, q, o)
	if e != nil {
		return nil, e
	}
	targets := make([]Target, 0, len(rows))
	for _, row := range rows {
		t, e := Decode(row)
		if e != nil {
			return nil, e
		}
		targets = append(targets, t)
	}
	return targets, nil
}
func Confirmed(ctx context.Context, q store.Queryer, targets []Target, at int64, deny bool) (bool, error) {
	if len(targets) == 0 {
		return false, wire.ErrInvalid
	}
	if deny {
		stops, e := StopRevisions(ctx, q, targets)
		return stops != nil, e
	}
	rows, e := resources(ctx, q, targets[0].Scope.Owner)
	if e != nil {
		return false, e
	}
	proofs := lookupReceipts(rows)
	for _, t := range targets {
		if x, ok := proofs[t.Scope.Key()]; !ok || x.AppliedUntil <= at || x.Scope != t.Scope || x.Step.Action != t.Mode || x.Step.OpID != t.OpID {
			return false, nil
		}
	}
	return true, nil
}
func (r *Runner) Await(ctx context.Context, ts []Target, deny bool) error {
	t := time.NewTicker(75 * time.Millisecond)
	defer t.Stop()
	var checked int64
	for {
		if ok, e := Confirmed(ctx, r.DB, ts, r.now(), deny); ok || e != nil {
			return e
		}
		if deny && r.Connected != nil {
			// The durable stop has higher priority than the worker
			// waiting on it. An absent peer cannot acknowledge in this
			// session. Leave cleanup queued without occupying a slot.
			for _, v := range ts {
				if _, _, online := r.Connected(v.Scope.Object.Site.NodeID); !online {
					return wire.ErrReconcile
				}
			}
		}
		if !deny {
			// A pause or revocation wins even while the original caller
			// still holds the deployment worker. Let cleanup run promptly.
			if now := r.now(); now-checked >= 500 {
				checked = now
				s := ts[0].Scope
				it, e := ReadIntent(ctx, r.DB, s.Owner)
				if e != nil {
					return e
				}
				if it.S("intent") != Enabled || it.I("policy_epoch") != s.PolicyEpoch {
					return wire.ErrRestricted
				}
			}
			for _, v := range ts {
				if v.Mode == wire.Candidate && v.ActivationUntil <= r.now() {
					return wire.ErrRestricted
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}
