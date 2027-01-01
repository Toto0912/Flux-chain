package permission

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// A goal may already point at a new candidate. Only a positive, committed
// receipt replaces the running version and its dependency evidence.
type effective struct {
	Grant    wire.Authority
	Receipt  wire.Applied
	Required []wire.Scope
}

func saveEffective(ctx context.Context, tx *sql.Tx, a wire.Authority, proof wire.Applied) error {
	if !a.Permit.Committed || a.Permit.Mode == wire.Candidate {
		return nil
	}
	key := Key(a.Scope)
	row, e := store.One(ctx, tx, "SELECT scope_key,instance_id,goal,successes,effective FROM resource_authority WHERE scope_key=? FOR UPDATE", key)
	if e != nil {
		return e
	}
	t, e := Decode(row)
	if e != nil || t.Scope != a.Scope || t.OpID != a.Step.OpID {
		return wire.ErrConflict
	}
	var history decision.Successes
	if s := row.S("successes"); s != "" && json.Unmarshal([]byte(s), &history) != nil {
		return wire.ErrConflict
	}
	var prior effective
	if old := row.S("effective"); old != "" && json.Unmarshal([]byte(old), &prior) != nil {
		return wire.ErrConflict
	}
	if prior.Grant.Step.OpID != a.Step.OpID || prior.Grant.Step.Root != a.Step.Root || prior.Grant.Scope != a.Scope || prior.Grant.Permit.DrainUntil != a.Permit.DrainUntil {
		if e = control.OwnerChanged(ctx, tx, t.Scope.Owner.OwnerKind, t.Scope.Owner.OwnerID); e != nil {
			return e
		}
	}
	drop := history.Record(a, proof, true)
	if e = store.RequireOne(ctx, tx, `UPDATE resource_authority SET effective=?,successes=? WHERE scope_key=? AND applied_rev=?`,
		jsonText(effective{a, proof, t.Required}), jsonText(history), key, proof.AppliedRev); e != nil {
		return e
	}
	// A fresh preparation may have been written before resource_authority
	// existed. Promote only this exact preparation. A resume has no new one.
	if _, e = tx.ExecContext(ctx, `UPDATE resource_preparation SET published=staged,staged=NULL,state='published'
 WHERE scope_key=? AND state='ready' AND BINARY JSON_UNQUOTE(JSON_EXTRACT(staged,'$.step.opId'))=BINARY ? 
 AND JSON_EXTRACT(staged,'$.scope.pathRev')=? AND JSON_UNQUOTE(JSON_EXTRACT(staged,'$.scope.configDigest'))=?`, key, a.Step.OpID, a.Scope.PathRev, a.Scope.ConfigDigest); e != nil {
		return e
	}
	if drop == "" {
		return nil
	}
	// Candidates, drains and ambiguous records were never indexed. Keep
	// non-ordinary actions and pending operations independent of this window.
	_, e = tx.ExecContext(ctx, `DELETE FROM resource_step WHERE command_id=? AND scope_key=? AND state='applied'
 AND action IN ('autonomous','online') AND target_rev<?`, drop, key, proof.AppliedRev)
	return e
}

// PublishedBundle is independent of both the current goal and the step log.
// A candidate never replaces its own rollback configuration.
func PublishedBundle(ctx context.Context, q store.Queryer, t Target) (wire.Bundle, error) {
	row, e := store.One(ctx, q, "SELECT published FROM resource_preparation WHERE scope_key=?", Key(t.Scope))
	if e != nil {
		return wire.Bundle{}, e
	}
	var c wire.ResourceCommand
	s := t.Scope
	if wire.Decode([]byte(row.S("published")), &c) != nil || !c.Valid() || c.Bundle == nil || c.Step.Action != "prepare" ||
		c.Scope.Object != s.Object || c.Scope.Owner != s.Owner || c.Scope.ConfigDigest != s.ConfigDigest ||
		c.Scope.PathRev != s.PathRev || c.Scope.MemberDigest != s.MemberDigest || !slices.Equal(c.Meters, t.Meters) {
		return wire.Bundle{}, wire.ErrReconcile
	}
	return *c.Bundle, nil
}

// A preparation is recorded before its RPC. Keep even a lost acknowledgement
// cancellable, but never overwrite an already recorded outcome on retry.
func stage(ctx context.Context, tx *sql.Tx, c wire.ResourceCommand) error {
	if c.Step.Action != "prepare" {
		return nil
	}
	key := Key(c.Scope)
	row, err := store.One(ctx, tx, "SELECT command_id,digest,state,staged FROM resource_preparation WHERE scope_key=? FOR UPDATE", key)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, "INSERT INTO resource_preparation(scope_key,command_id,digest,staged,state) VALUES(?,?,?,?,'planned')", key, c.Step.CommandID, c.Step.Digest, jsonText(c))
		return err
	}
	if err != nil {
		return err
	}
	if row.S("command_id") == c.Step.CommandID {
		if row.S("digest") != c.Step.Digest {
			return wire.ErrConflict
		}
		if row.S("state") == "cancelled" {
			return wire.ErrRestricted
		}
		return nil
	}
	// A planned restoration can replace a staged route with a higher path
	// revision. It cannot remove the published version.
	if c.Route == nil {
		return wire.ErrConflict
	}
	if row.S("state") != "published" {
		var old wire.ResourceCommand
		if wire.Decode([]byte(row.S("staged")), &old) != nil || old.Scope.PathRev >= c.Scope.PathRev || !c.Route.Restore {
			return wire.ErrConflict
		}
	}
	return store.RequireOne(ctx, tx, "UPDATE resource_preparation SET command_id=?,digest=?,staged=?,state='planned',outcome=NULL WHERE scope_key=?", c.Step.CommandID, c.Step.Digest, jsonText(c), key)
}

func CancellationRequired(ctx context.Context, q store.Queryer, c wire.ResourceCommand) (bool, error) {
	row, e := store.One(ctx, q, "SELECT command_id,digest,state FROM resource_preparation WHERE scope_key=?", Key(c.Scope))
	if errors.Is(e, sql.ErrNoRows) {
		return false, nil
	}
	if e != nil {
		return false, e
	}
	if row.S("command_id") != c.Step.CommandID || row.S("digest") != c.Step.Digest {
		return false, wire.ErrConflict
	}
	switch row.S("state") {
	case "planned", "ready":
		return true, nil
	case "rejected", "cancelled":
		return false, nil
	default:
		return false, wire.ErrConflict
	}
}

func finishPreparation(ctx context.Context, tx *sql.Tx, c wire.ResourceCommand, r wire.Applied) error {
	switch c.Step.Action {
	case "prepare":
		state := "ready"
		if r.Result == "REJECTED" {
			state = "rejected"
		}
		return store.RequireOne(ctx, tx, `UPDATE resource_preparation SET state=?,outcome=? WHERE scope_key=? AND command_id=? AND digest=? AND state IN ('planned',?)`, state, jsonText(r), Key(c.Scope), c.Step.CommandID, c.Step.Digest, state)
	case "cancel":
		if e := store.RequireOne(ctx, tx, `UPDATE resource_preparation SET state='cancelled',outcome=? WHERE scope_key=? AND state IN ('planned','ready','cancelled') AND BINARY JSON_UNQUOTE(JSON_EXTRACT(staged,'$.step.opId'))=BINARY ?`, jsonText(r), Key(c.Scope), c.Step.OpID); e != nil {
			return e
		}
		_, e := tx.ExecContext(ctx, `UPDATE resource_step s JOIN resource_preparation p ON p.command_id=s.command_id SET s.state='superseded' WHERE p.scope_key=? AND s.action='prepare' AND s.state='planned'`, Key(c.Scope))
		return e
	}
	return nil
}

// A delete can outlive both the rule and its last active member. This exact
// task must still be able to distinguish a managed rule from a legacy one.
func PendingRemoval(ctx context.Context, q store.Queryer, owner wire.Owner) (string, error) {
	if owner.OwnerKind != "forward" {
		return "", nil
	}
	row, e := store.One(ctx, q, `SELECT o.token FROM forward_operation o LEFT JOIN forward f ON f.id=o.forward_id
 WHERE o.forward_id=? AND (o.operation_type='remove' OR f.id IS NULL)`, owner.OwnerID)
	if errors.Is(e, sql.ErrNoRows) {
		return "", nil
	}
	if e != nil {
		return "", e
	}
	if row.S("token") == "" {
		return "", wire.ErrReconcile
	}
	return row.S("token"), nil
}

// RemovalEvidence retains only the proof, never permission to start. When
// the main row has gone the task's original owner and token still apply.
type RemovalEvidence struct {
	Owner   wire.Owner
	Token   string
	Members []wire.Scope
}

func RemovalReferences(ctx context.Context, q store.Queryer, owner wire.Owner) (RemovalEvidence, error) {
	token, err := PendingRemoval(ctx, q, owner)
	ref := RemovalEvidence{Owner: owner, Token: token}
	if err != nil || token == "" {
		return ref, err
	}
	rows, err := store.Rows(ctx, q, "SELECT scope_key,goal,instance_id,generation,node_id FROM resource_authority WHERE owner_kind='forward' AND owner_id=? AND purpose='retired' ORDER BY scope_key", owner.OwnerID)
	if err != nil {
		return ref, err
	}
	for _, row := range rows {
		target, err := Decode(row)
		if err != nil || target.Scope.Owner != owner || target.Scope.Object.Generation != row.I("generation") || target.Scope.Object.Site.NodeID != row.I("node_id") {
			return ref, wire.ErrReconcile
		}
		ref.Members = append(ref.Members, target.Scope)
	}
	return ref, nil
}

// A timestamp or a durable negative intent alone is not physical closure.
func stopped(row Row, s wire.Scope, minimum int64) bool {
	var stop wire.Restriction
	var proof wire.Applied
	return row.I("blocked_at") > 0 && row.I("planned_until") == 0 &&
		json.Unmarshal([]byte(row.S("stop_decision")), &stop) == nil && stop.Valid() &&
		stop.Scope.Key() == s.Key() && stop.DenyRev >= minimum && row.I("applied_rev") == stop.DenyRev &&
		json.Unmarshal([]byte(row.S("stop_proof")), &proof) == nil && verify(proof, stop.Scope, stop.Step, 0, 0, true)
}

// StopRevisions reads the physical proof and the required fence together.
// In particular a pause followed by a delete must wait for the second
// decision. The earlier receipt cannot select a different retirement ID.
func StopRevisions(ctx context.Context, q store.Queryer, ts []Target) (map[string]int64, error) {
	if len(ts) == 0 {
		return nil, wire.ErrInvalid
	}
	o := ts[0].Scope.Owner
	rs, e := store.Rows(ctx, q, `SELECT a.scope_key,a.applied_rev,a.blocked_at,a.planned_until,a.stop_proof,a.stop_decision,n.deny_rev
 FROM resource_authority a JOIN node_authority_sync n ON n.node_id=a.node_id AND n.scope_kind=a.owner_kind AND n.scope_id=a.owner_id
 WHERE a.owner_kind=? AND a.owner_id=? AND a.purpose<>'retired' AND n.deny_rev>0 AND a.applied_rev=n.deny_rev`, o.OwnerKind, o.OwnerID)
	if e != nil {
		return nil, e
	}
	found := make(map[string]Row, len(rs))
	for _, v := range rs {
		found[v.S("scope_key")] = v
	}
	revs := make(map[string]int64, len(ts))
	for _, t := range ts {
		k := Key(t.Scope)
		v, ok := found[k]
		if !ok || !stopped(v, t.Scope, v.I("deny_rev")) {
			return nil, nil
		}
		revs[k] = v.I("deny_rev")
	}
	return revs, nil
}

// ResumeRetirement pins the one physical end of this generation across a
// lost reply or a failure between the receipt and Retire. Never transfer
// evidence to another payload (e.g. a newly reviewed permanent meter gap).
// Operation still enforces the immutable registration and current window.
func ResumeRetirement(ctx context.Context, q store.Queryer, c *wire.ResourceCommand) error {
	if !c.Valid() || c.Step.Action != "retire" || c.Step.Root != (wire.Root{}) {
		return wire.ErrInvalid
	}
	rows, e := store.Rows(ctx, q, `SELECT * FROM resource_step WHERE scope_key=? AND action='retire' AND state IN ('applied','planned') ORDER BY state='applied' DESC,op_seq,command_id`, Key(c.Scope))
	if e != nil {
		return e
	}
	for _, v := range rows {
		x, e := control.ReadDecision(v, c.Scope.Object.Site)
		if e != nil {
			return e
		}
		if x.Scope == c.Scope && x.Step.StepID == c.Step.StepID && x.Step.Matches(c.Scope, c.Payload()) {
			c.Step = x.Step
			return nil
		}
	}
	return nil
}
