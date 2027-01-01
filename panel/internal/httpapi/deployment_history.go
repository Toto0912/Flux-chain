package httpapi

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const deploymentBatch = 32
const deploymentKeep = 8

type DeploymentCursor struct {
	Kind     string `json:"kind"`
	ID       int64  `json:"id"`
	Revision int64  `json:"revision"`
}

func (c DeploymentCursor) valid() bool {
	return (c.Kind == "forward" || c.Kind == "chain") && c.ID > 0 && c.Revision > 0
}

type DeploymentReport struct {
	Scanned  int               `json:"scanned"`
	Eligible int               `json:"eligible"`
	Nodes    int               `json:"eligibleNodes"`
	Commands int               `json:"eligibleCommands"`
	Bytes    int64             `json:"eligiblePlanAndReceiptBytes"`
	Skipped  map[string]int    `json:"skipped"`
	Next     *DeploymentCursor `json:"next,omitempty"`
}

type deploymentKey struct {
	DeploymentCursor
	op string
}
type deploymentProof struct {
	nodes, commands int
	bytes           int64
}

// Use the unique owner/revision index. Advance past protected rows as well,
// so an unavailable owner cannot keep the rest of the queue from moving.
func deploymentKeys(ctx context.Context, q store.Queryer, after DeploymentCursor, limit int) ([]deploymentKey, error) {
	stmt := "SELECT owner_kind,owner_id,rev,op_id FROM engine_operation FORCE INDEX(uk_engine_op_owner_rev)"
	var args []any
	if after != (DeploymentCursor{}) {
		stmt += ` WHERE owner_kind<? OR (owner_kind=? AND (owner_id<? OR (owner_id=? AND rev<?)))`
		args = []any{after.Kind, after.Kind, after.ID, after.ID, after.Revision}
	}
	stmt += " ORDER BY owner_kind DESC,owner_id DESC,rev DESC LIMIT ?"
	rows, e := store.Rows(ctx, q, stmt, append(args, limit)...)
	if e != nil {
		return nil, e
	}
	keys := make([]deploymentKey, 0, len(rows))
	for _, r := range rows {
		keys = append(keys, deploymentKey{DeploymentCursor{r.S("owner_kind"), r.I("owner_id"), r.I("rev")}, r.S("op_id")})
	}
	return keys, nil
}

func (r *DeploymentReport) record(key deploymentKey, p deploymentProof, reason string) {
	r.Scanned++
	if r.Scanned == deploymentBatch {
		next := key.DeploymentCursor
		r.Next = &next
	}
	if reason != "" {
		if r.Skipped == nil {
			r.Skipped = map[string]int{}
		}
		r.Skipped[reason]++
		return
	}
	r.Eligible++
	r.Nodes += p.nodes
	r.Commands += p.commands
	r.Bytes += p.bytes
}

// DeploymentCounts is requested explicitly by the CLI or at the start of a
// browser preview. Loading the website settings does not count history rows.
func (a *App) DeploymentCounts(ctx context.Context) (Row, error) {
	return store.One(ctx, a.DB, `SELECT (SELECT COUNT(*) FROM engine_operation) AS operations,
     (SELECT COUNT(*) FROM engine_operation_node) AS nodes,
     (SELECT COUNT(*) FROM engine_operation_command) AS commands`)
}

// Preview never advances the worker, reserves a job, or takes write locks.
// A continuation represents another short consistent snapshot.
func (a *App) PreviewDeployments(ctx context.Context, after DeploymentCursor) (DeploymentReport, error) {
	var out DeploymentReport
	tx, err := a.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	counter, err := store.Allocation(ctx, tx, false)
	if err != nil {
		return out, err
	}
	keys, err := deploymentKeys(ctx, tx, after, deploymentBatch)
	if err != nil {
		return out, err
	}
	for _, key := range keys {
		p, reason, e := a.inspectDeployment(ctx, tx, counter, key, "")
		if e != nil {
			return DeploymentReport{}, e
		}
		out.record(key, p, reason)
	}
	return out, nil
}

// Call with a consistent read snapshot or under the business guard and
// owner lock. No result from a previous preview authorizes deletion.
func (a *App) inspectDeployment(ctx context.Context, tx *sql.Tx, counter store.Counter, k deploymentKey, lock string) (deploymentProof, string, error) {
	var p deploymentProof
	if counter.Restore.Held() {
		return p, "restore", nil
	}
	if !k.valid() {
		return p, "invalidOwner", nil
	}
	current, e := store.One(ctx, tx, "SELECT * FROM "+permission.Table(k.Kind)+" WHERE id=?"+lock, k.ID)
	if errors.Is(e, sql.ErrNoRows) {
		return p, "removedOwner", nil
	}
	if e != nil {
		return p, "", e
	}
	op, e := store.One(ctx, tx, "SELECT * FROM engine_operation WHERE op_id=?"+lock, k.op)
	if errors.Is(e, sql.ErrNoRows) {
		return p, "changed", nil
	}
	if e != nil {
		return p, "", e
	}
	if op.S("owner_kind") != k.Kind || op.I("owner_id") != k.ID || op.I("rev") != k.Revision || op.S("op_id") != k.op {
		return p, "changed", nil
	}
	if op.S("operation_kind") != "update" || op.S("phase") != "CONFIRMED" {
		return p, "otherOperation", nil
	}
	if op["failure_category"] != nil || op["error"] != nil || op.I("claim_until") != 0 || op.I("retry_at") != 0 || op.I("attempt_count") != 0 {
		return p, "retry", nil
	}
	j, e := engine.ReadJob(op)
	var prior Row
	if e != nil || j.Mode != "edit" || j.FromGost || j.Switch != "" || j.Recovery != 0 || j.Expected[j.Entry] != op.I("expected_rev") ||
		wire.Decode([]byte(op.S("old_plan")), &prior) != nil || prior.I("id") != k.ID || prior.I("confirmed_rev") != j.Previous || prior.I("user_id") != j.Next.I("user_id") {
		return p, "invalidPlan", nil
	}
	if a.Control.OriginalDeployment(groupKey(k.Kind, k.ID), "nftables", j.Rev, j.Meter) {
		return p, "migration", nil
	}
	// Count actual confirmed edits, not the distance from the revision floor.
	_, e = store.One(ctx, tx, `SELECT rev FROM engine_operation WHERE owner_kind=? AND owner_id=? AND rev>?
 AND operation_kind='update' AND phase='CONFIRMED' ORDER BY rev DESC LIMIT ?,1`, k.Kind, k.ID, k.Revision, deploymentKeep-1)
	if errors.Is(e, sql.ErrNoRows) {
		return p, "recent", nil
	}
	if e != nil {
		return p, "", e
	}
	if reason, err := a.stableSuccessor(ctx, tx, j, current, counter.Installation); err != nil || reason != "" {
		return p, reason, err
	}
	if held, err := deploymentReferenced(ctx, tx, j, counter.Installation); err != nil || held {
		return p, "referenced", err
	}
	nodes, commands, e := deploymentReceipts(ctx, tx, j.Op, lock)
	if e != nil {
		return p, "", e
	}
	for _, cmd := range commands {
		if cmd.I("attempt_count") > 1 {
			return p, "retry", nil
		}
	}
	scopes := a.preparedHistory(j, counter.Installation, nodes, commands)
	if len(scopes) == 0 {
		return p, "invalidReadback", nil
	}
	if held, err := retainedScopes(ctx, tx, scopes); err != nil || held {
		return p, "referenced", err
	}
	if reason, err := historyMeters(ctx, tx, j, counter.Installation, lock); err != nil || reason != "" {
		return p, reason, err
	}
	p.nodes, p.commands = len(nodes), len(commands)
	p.bytes = int64(len(op.S("old_plan")) + len(op.S("new_plan")))
	for _, c := range commands {
		p.bytes += int64(len(c.S("last_receipt")))
	}
	return p, "", nil
}

func deploymentReceipts(ctx context.Context, tx *sql.Tx, op, lock string) ([]Row, []Row, error) {
	nodes, err := store.Rows(ctx, tx, "SELECT * FROM engine_operation_node WHERE op_id=? ORDER BY node_id"+lock, op)
	if err != nil {
		return nil, nil, err
	}
	commands, err := store.Rows(ctx, tx, "SELECT * FROM engine_operation_command WHERE op_id=? ORDER BY command_id"+lock, op)
	return nodes, commands, err
}

func (a *App) stableSuccessor(ctx context.Context, tx *sql.Tx, j *engine.Job, current Row, installation string) (string, error) {
	rev := current.I("confirmed_rev")
	if rev <= j.Rev || rev != current.I("desired_rev") || current.I("status") < 0 || current.S("effective_engine") != "nftables" || current.I("user_id") != j.Next.I("user_id") {
		return "unstable", nil
	}
	latest, e := store.One(ctx, tx, `SELECT o.*, f.max_rev, f.max_policy_epoch FROM engine_operation o
 LEFT JOIN engine_owner_floor f ON f.owner_kind=o.owner_kind AND f.owner_id=o.owner_id
 WHERE o.owner_kind=? AND o.owner_id=? ORDER BY o.rev DESC LIMIT 1`, j.Owner.Kind, j.Owner.ID)
	if errors.Is(e, sql.ErrNoRows) {
		return "unstable", nil
	}
	if e != nil {
		return "", e
	}
	if latest.I("rev") != rev || latest.S("phase") != "CONFIRMED" || latest.I("retry_at") != 0 || latest.I("claim_until") != 0 {
		return "unstable", nil
	}
	next, e := engine.ReadJob(latest)
	if e != nil || next.Next.I("user_id") != current.I("user_id") || latest.I("max_rev") < rev || latest.I("max_policy_epoch") < next.Epoch {
		return "invalidSuccessor", nil
	}
	// A confirmed owner row alone is insufficient after a partial restore.
	// Require the same correlated preparation evidence as for the old job.
	nodes, commands, e := deploymentReceipts(ctx, tx, next.Op, "")
	if e != nil {
		return "", e
	}
	if len(a.preparedHistory(next, installation, nodes, commands)) == 0 {
		return "invalidSuccessor", nil
	}
	if j.Chain() {
		var meta Row
		if wire.Decode([]byte(current.S("endpoint_ports_json")), &meta) != nil || meta.S("deploymentId") != next.Op || meta.I("confirmedRevision") != rev {
			return "chainPointer", nil
		}
	}
	if e = permission.Editable(ctx, tx, ownerOf(j)); errors.Is(e, sql.ErrNoRows) || errors.Is(e, wire.ErrRestricted) {
		return "frozen", nil
	}
	return "", e
}

// References with a precise generation protect that generation. Ambiguous
// in-flight journals protect only their owner. Closed create requests and
// meter provenance are not live execution references.
func deploymentReferenced(ctx context.Context, tx *sql.Tx, j *engine.Job, installation string) (bool, error) {
	kind, id := j.Owner.Kind, j.Owner.ID
	pending := "SELECT 1 FROM forward_operation WHERE forward_id=?"
	if j.Chain() {
		pending = "SELECT 1 FROM chain_cleanup WHERE chain_id=?"
	}
	return exists(ctx, tx, pending+`
 UNION ALL SELECT 1 FROM engine_operation WHERE owner_kind=? AND owner_id=? AND
 (phase NOT IN ('CONFIRMED','DONE','ROLLED_BACK','FAILED','REJECTED') OR retry_at>0 OR claim_until>0)
 UNION ALL SELECT 1 FROM engine_switch WHERE owner_kind=? AND owner_id=? AND (finished_at IS NULL OR revision=?)
 UNION ALL SELECT 1 FROM engine_resource WHERE owner_kind=? AND owner_id=? AND (generation=? OR op_id=? OR binding_id=?)
 UNION ALL SELECT 1 FROM node_port_reservation WHERE reservation_id=? OR resource_ref=?
 UNION ALL SELECT 1 FROM resource_step WHERE op_id=?
 UNION ALL SELECT 1 FROM resource_authority WHERE owner_kind=? AND owner_id=? AND generation=?
 UNION ALL SELECT 1 FROM authority_operation WHERE installation_key=? AND root_id=?
 UNION ALL SELECT 1 FROM authority_operation a JOIN authority_member m USING(installation_key,op_seq)
 WHERE a.owner_kind=? AND a.owner_id=? AND (m.generation=? OR m.op_id=?)`,
		id, kind, id, kind, id, j.Rev, kind, id, j.Rev, j.Op, j.Binding, j.Op, j.Op, j.Op, kind, id, j.Rev, store.InstallationKey(installation), j.Op, kind, id, j.Rev, j.Op)
}
