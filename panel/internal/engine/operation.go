package engine

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type Row = store.Row

// A Job contains only immutable deployment inputs. Never put a node secret,
// echo key, health proof or a live session credential in the operation.
type Job struct {
	Stamp
	Owner                                   nft.OwnerRef
	Entry                                   int64
	Mode                                    string
	Previous, PreviousEpoch, PreviousStatus int64
	Next                                    Row
	Items                                   Group
	Order                                   []int64 // exit first, ingress last
	Origins                                 map[int64]nft.Identity
	Expected                                map[int64]int64
	FromGost                                bool
	Switch                                  string
	Recovery                                int64
}

func (j *Job) Chain() bool { return j.Owner.Kind == "chain" }
func (j *Job) Table() string {
	if j.Chain() {
		return "forward_chain"
	}
	return "forward"
}
func (j *Job) Actions() []string {
	if j.Paused {
		return []string{"prepare"}
	}
	if j.Chain() {
		return []string{"prepare", "activate"}
	}
	return []string{"activate"}
}

func Advance(ctx context.Context, tx *sql.Tx, owner nft.OwnerRef, rev, epoch, at int64, issueRevision bool) (int64, int64, error) {
	if owner.ID < 1 || (owner.Kind != "chain" && owner.Kind != "forward") {
		return 0, 0, store.ErrConflict
	}
	_, e := tx.ExecContext(ctx, `INSERT INTO engine_owner_floor(owner_kind,owner_id,max_rev,max_policy_epoch,updated_at)
 VALUES(?,?,?,?,?) ON DUPLICATE KEY UPDATE max_rev=GREATEST(max_rev,VALUES(max_rev)),max_policy_epoch=GREATEST(max_policy_epoch,VALUES(max_policy_epoch)),updated_at=VALUES(updated_at)`, owner.Kind, owner.ID, rev, epoch, at)
	if e != nil {
		return 0, 0, e
	}
	r, e := store.One(ctx, tx, "SELECT * FROM engine_owner_floor WHERE owner_kind=? AND owner_id=? FOR UPDATE", owner.Kind, owner.ID)
	if e != nil {
		return 0, 0, e
	}
	rev, epoch = r.I("max_rev"), r.I("max_policy_epoch")
	if rev == math.MaxInt64 || epoch == math.MaxInt64 || rev < 0 || epoch < 0 {
		return 0, 0, store.ErrConflict
	}
	if issueRevision {
		rev++
	}
	epoch++
	return rev, epoch, store.RequireOne(ctx, tx, "UPDATE engine_owner_floor SET max_rev=?,max_policy_epoch=?,updated_at=? WHERE owner_kind=? AND owner_id=?", rev, epoch, at, owner.Kind, owner.ID)
}

func Begin(ctx context.Context, tx *sql.Tx, kind string, id int64, mode string, old, next Row, paused bool) (*Job, error) {
	at := time.Now().UnixMilli()
	o := nft.OwnerRef{Kind: kind, ID: id}
	rev, epoch, e := Advance(ctx, tx, o, max(old.I("desired_rev"), old.I("confirmed_rev")), old.I("policy_epoch"), at, true)
	if e != nil {
		return nil, e
	}
	op, lease := "fwd", 90
	if kind == "chain" {
		op, lease = "chain", 120
	}
	stamp := Stamp{Rev: rev, Epoch: epoch, Meter: at, Op: fmt.Sprintf("op-%s-%d-%d", op, id, rev), Binding: "ub-" + wire.ID(), Lease: lease, Paused: paused}
	j := &Job{Stamp: stamp, Owner: o, Mode: mode, Next: next, Previous: old.I("confirmed_rev"), PreviousEpoch: old.I("policy_epoch"), PreviousStatus: old.I("status"), Expected: map[int64]int64{}, Origins: map[int64]nft.Identity{}}
	// A rule may have moved from another node. Its global confirmed revision
	// is not the local revision on a node without this live generation.
	rows, e := store.Rows(ctx, tx, "SELECT DISTINCT node_id FROM engine_resource WHERE owner_kind=? AND owner_id=? AND generation=? AND state IN ('active','paused','prepared')", kind, id, j.Previous)
	if e != nil {
		return nil, e
	}
	for _, r := range rows {
		j.Expected[r.I("node_id")] = j.Previous
	}
	return j, nil
}
func encode(obj any) string  { b, _ := json.Marshal(obj); return string(b) }
func hash(raw string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(raw))) }
func (j *Job) validate() error {
	n := len(j.Order)
	if j.Owner.ID < 1 || j.Next.I("id") != j.Owner.ID || n == 0 || j.Entry <= 0 || j.Entry != j.Order[n-1] || len(j.Items) != n || j.Op == "" || j.Rev <= 0 || j.Epoch <= 0 || j.Binding == "" {
		return store.ErrConflict
	}
	seen := map[int64]bool{}
	for _, id := range j.Order {
		if id < 1 || seen[id] || len(j.Items[id]) == 0 || j.Origins[id].InstanceID == "" {
			return store.ErrConflict
		}
		seen[id] = true
		for _, it := range j.Items[id] {
			if it.OwnerID != j.Owner.ID || it.OwnerKind != j.Owner.Kind || it.Generation != j.Rev || it.ResourceID == "" || it.TargetHealth != nil && it.TargetHealth.UDPEchoKey != "" {
				return store.ErrConflict
			}
		}
	}
	return nil
}

// Retiring an installed trial never rewinds the node's owner watermark.
// The business revision can therefore be older than the last successful
// preparation. Use only a correlated receipt from the same installation.
func (j *Job) priorPreparation(ctx context.Context, tx *sql.Tx) error {
	prior := j.Expected[j.Entry]
	if j.Chain() || prior == 0 || j.Rev <= prior+1 {
		return nil
	}
	row, e := store.One(ctx, tx, `SELECT o.op_id,o.rev,c.command_id,c.last_receipt
      FROM engine_operation o JOIN engine_operation_command c ON c.op_id=o.op_id
      WHERE o.owner_kind=? AND o.owner_id=? AND o.rev>? AND o.rev<? AND c.node_id=?
      AND c.action='prepare' AND c.phase='PREPARED' AND c.last_receipt IS NOT NULL
      ORDER BY o.rev DESC LIMIT 1`, j.Owner.Kind, j.Owner.ID, prior, j.Rev, j.Entry)
	if errors.Is(e, sql.ErrNoRows) {
		return nil
	}
	if e != nil {
		return e
	}
	var p nft.PlanReceipt
	if json.Unmarshal([]byte(row.S("last_receipt")), &p) != nil || !p.Success || p.OperationID != row.S("op_id") || p.CommandID != row.S("command_id") || p.Owner != j.Owner || p.NodeID != j.Entry || p.InstanceID != j.Origins[j.Entry].InstanceID || p.ObservedRevision != row.I("rev") || p.Revision != p.ObservedRevision {
		return ErrEvidence
	}
	j.Expected[j.Entry] = p.ObservedRevision
	return nil
}

func (j *Job) Register(ctx context.Context, tx *sql.Tx, ports Ports, binding, previous Row) error {
	if e := j.validate(); e != nil {
		return e
	}
	if e := j.priorPreparation(ctx, tx); e != nil {
		return e
	}
	if e := Reserve(ctx, tx, j.Owner, j.Op, ports, j.Meter); e != nil {
		return e
	}
	kind, id := j.Owner.Kind, j.Owner.ID
	at := j.Meter
	data := encode(j)
	if data == "" {
		return store.ErrConflict
	}
	opKind := j.Mode
	if opKind == "edit" {
		opKind = "update"
	}
	if j.FromGost {
		opKind = "migrate_to_nft"
	}
	_, e := store.Insert(ctx, tx, "engine_operation", Row{"op_id": j.Op, "owner_kind": kind, "owner_id": id, "rev": j.Rev, "expected_rev": j.Expected[j.Entry], "policy_epoch": j.Epoch, "operation_kind": opKind, "phase": "PLANNED", "idempotency_key": j.Op + ":" + j.Actions()[0], "old_plan": encode(previous), "new_plan": data, "request_digest": hash(data), "updated_at": at})
	if e != nil {
		return e
	}
	b := Row{"source_version": "2.0.0", "binding_id": j.Binding, "owner_id": id, "owner_kind": kind, "node_id": j.Entry, "valid_from": at, "created_at": at, "updated_at": at}
	for k, v := range binding {
		if v != nil {
			b[k] = v
		}
	}
	if e = store.RegisterBinding(ctx, tx, b); e != nil {
		return e
	}
	for _, node := range j.Order {
		if _, e = store.Insert(ctx, tx, "engine_operation_node", Row{"op_id": j.Op, "node_id": node, "phase": "PLANNED", "boot_id": j.Origins[node].BootID, "updated_at": at}); e != nil {
			return e
		}
		for _, it := range j.Items[node] {
			r := Row{"owner_kind": kind, "owner_id": id, "node_id": node, "resource_id": it.ResourceID, "op_id": j.Op, "generation": j.Rev, "policy_epoch": j.Epoch,
				"meter_epoch": it.MeterEpoch, "role": it.Role, "protocol": it.Transport, "family": it.Family, "listen_ip": it.Listen.IP, "port": it.Listen.Port, "probe_port": it.ProbePort,
				"service_name": it.ServiceName, "state": "unconfirmed", "updated_at": at}
			if it.BindingID != "" {
				r["binding_id"] = it.BindingID
			}
			if it.Next != nil {
				r["target_json"] = encode(it.Next)
			} else {
				r["target_json"] = encode(it.Targets)
			}
			if it.AllowedPeers != nil {
				r["allowed_peers_json"] = encode(it.AllowedPeers)
			}
			if _, e = store.Insert(ctx, tx, "engine_resource", r); e != nil {
				return e
			}
		}
	}
	return store.RequireOne(ctx, tx, "UPDATE "+j.Table()+" SET desired_rev=?,policy_epoch=? WHERE id=? AND desired_rev=? AND policy_epoch=?", j.Rev, j.Epoch, id, previous.I("desired_rev"), previous.I("policy_epoch"))
}

func ReadJob(r Row) (*Job, error) {
	var j Job
	raw := r.S("new_plan")
	if raw == "" || hash(raw) != r.S("request_digest") || wire.Decode([]byte(raw), &j) != nil || j.Op != r.S("op_id") || j.Owner.Kind != r.S("owner_kind") || j.Owner.ID != r.I("owner_id") || j.Epoch != r.I("policy_epoch") || j.Rev != r.I("rev") {
		return nil, errors.New("invalid deployment journal")
	}
	return &j, j.validate()
}
func Load(ctx context.Context, q store.Queryer, op string) (*Job, error) {
	r, e := store.One(ctx, q, "SELECT * FROM engine_operation WHERE op_id=?", op)
	if e != nil {
		return nil, e
	}
	return ReadJob(r)
}
func (j *Job) Phase(ctx context.Context, q store.Queryer, phase string) error {
	return store.RequireOne(ctx, q, "UPDATE engine_operation SET phase=?,failure_category=NULL,error=NULL,retry_at=0,updated_at=? WHERE op_id=? AND phase NOT IN ('CONFIRMED','DONE','ROLLED_BACK','FAILED','BLOCKED')", phase, time.Now().UnixMilli(), j.Op)
}
func (j *Job) Pending(ctx context.Context, db *store.DB, category, msg string) error {
	now := time.Now().UnixMilli()
	return db.Tx(ctx, func(tx *sql.Tx) error {
		delay := int64(1500)
		if j.Mode == AutoRecover {
			attempts, e := store.Scalar(ctx, tx, "SELECT attempt_count FROM engine_operation WHERE op_id=? FOR UPDATE", j.Op)
			if e != nil {
				return e
			}
			delay = RecoveryDelay(min(3, int(attempts))).Milliseconds()
		}
		if err := store.RequireOne(ctx, tx, "UPDATE engine_operation SET phase='APPLY_UNCONFIRMED',failure_category=?,error=?,retry_at=?,attempt_count=attempt_count+1,updated_at=? WHERE op_id=? AND phase NOT IN ('CONFIRMED','DONE','ROLLED_BACK','FAILED','BLOCKED')", category, msg, now+delay, now, j.Op); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "UPDATE node_port_reservation SET phase='UNCONFIRMED',updated_at=? WHERE reservation_id=? AND phase IN ('PREPARING','PREPARED')", now, j.Op)
		return err
	})
}

func (j *Job) Confirm(ctx context.Context, tx *sql.Tx, at int64) error {
	if e := ConfirmPorts(ctx, tx, j.Op, at); e != nil {
		return e
	}
	kind, id := j.Owner.Kind, j.Owner.ID
	for _, n := range j.Order {
		if _, err := tx.ExecContext(ctx, "UPDATE engine_resource SET policy_epoch=? WHERE owner_kind=? AND owner_id=? AND node_id=? AND generation<?", j.Epoch, kind, id, n, j.Rev); err != nil {
			return err
		}
	}
	if err := RetirePrevious(ctx, tx, j.Owner, j.Op, j.Binding, j.Previous, j.Rev, at); err != nil {
		return err
	}
	return j.Phase(ctx, tx, "CONFIRMED")
}

// Keep the old binding and the port claim until the node proves retirement.
// This transition is the same when the replacement is served by GOST.
func RetirePrevious(ctx context.Context, tx *sql.Tx, owner nft.OwnerRef, op, binding string, previous, rev, at int64) error {
	kind, id := owner.Kind, owner.ID
	if _, err := tx.ExecContext(ctx, "UPDATE engine_resource SET state='draining',updated_at=? WHERE owner_kind=? AND owner_id=? AND generation<? AND state NOT IN ('draining','retired','removed')", at, kind, id, rev); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE node_port_reservation SET phase='DRAINING',updated_at=? WHERE owner_kind=? AND owner_id=? AND reservation_id<>? AND phase='ACTIVE'", at, kind, id, op); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE engine_usage_binding SET settlement_status='FROZEN',valid_to=?,updated_at=? WHERE owner_kind=? AND owner_id=? AND binding_id<>? AND source_version='2.0.0' AND settlement_status='ACTIVE' AND binding_id IN (SELECT r.binding_id FROM engine_resource r WHERE r.owner_kind=? AND r.owner_id=? AND r.generation=? AND r.state='draining')", at, at, kind, id, binding, kind, id, previous); err != nil {
		return err
	}
	return nil
}
