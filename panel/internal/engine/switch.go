package engine

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// A transition is the durable link between the two service managers.
// Goal holds only the new GOST configuration. The original stays in the
// owner row until commit. For nftables the signed Job serves as the goal.
// Never send this internal record to the browser.
type Transition struct {
	ID, Target, Phase          string
	Owner                      nft.OwnerRef
	Revision, Started, Updated int64
	Finished                   bool
	Details                    SwitchDetails
}
type SwitchDetails struct {
	Goal    Row           `json:"goal,omitempty"`
	Nodes   map[int64]Row `json:"v2Receipts,omitempty"`
	Waiting Row           `json:"waiting,omitempty"`
}

func StartSwitch(ctx context.Context, tx *sql.Tx, o nft.OwnerRef, to string, rev int64, goal Row) (string, error) {
	now := time.Now().UnixMilli()
	id, phase := "sw-"+wire.ID(), "STOPPING_GOST"
	if to == "gost" {
		phase = "RETIRING_NFT"
	}
	var current string
	err := tx.QueryRowContext(ctx, "SELECT task_id FROM engine_switch WHERE owner_kind=? AND owner_id=? AND finished_at IS NULL FOR UPDATE", o.Kind, o.ID).Scan(&current)
	if err == nil {
		return "", store.ErrConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO engine_switch(owner_kind,owner_id,task_id,target_engine,phase,revision,started_at,updated_at,node_details)
 VALUES(?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE task_id=VALUES(task_id),target_engine=VALUES(target_engine),phase=VALUES(phase),revision=VALUES(revision),started_at=VALUES(started_at),updated_at=VALUES(updated_at),finished_at=NULL,node_details=VALUES(node_details)`,
		o.Kind, o.ID, id, to, phase, rev, now, now, encode(SwitchDetails{Goal: goal}))
	return id, err
}
func TransitionRow(r Row) (*Transition, error) {
	t := &Transition{ID: r.S("task_id"), Target: r.S("target_engine"), Phase: r.S("phase"), Owner: nft.OwnerRef{Kind: r.S("owner_kind"), ID: r.I("owner_id")}, Revision: r.I("revision"), Started: r.I("started_at"), Updated: r.I("updated_at"), Finished: r.I("finished_at") > 0}
	if t.ID == "" || wire.Decode([]byte(r.S("node_details")), &t.Details) != nil {
		return nil, store.ErrConflict
	}
	if t.Details.Nodes == nil {
		t.Details.Nodes = map[int64]Row{}
		// Only a completed transition can be projected from the unversioned
		// v1.9.9 numeric keys. Never feed them to the v2 retry path.
		var raw Row
		if wire.Decode([]byte(r.S("node_details")), &raw) != nil {
			return nil, store.ErrConflict
		}
		for key, value := range raw {
			n, e := strconv.ParseInt(key, 10, 64)
			if e != nil || n < 1 || strconv.FormatInt(n, 10) != key {
				continue
			}
			if !t.Finished {
				return nil, store.ErrConflict
			}
			var record Row
			if wire.Convert(value, &record) != nil || record.I("nodeId") != n {
				continue
			}
			safe := Row{"nodeId": n}
			for _, k := range []string{"acknowledged", "ackAt", "retired", "resources", "problem"} {
				if v, ok := record[k]; ok {
					safe[k] = v
				}
			}
			t.Details.Nodes[n] = safe
		}
	}
	for id, r := range t.Details.Nodes {
		if id <= 0 || r.I("nodeId") != id {
			return nil, store.ErrConflict
		}
	}
	return t, nil
}
func LoadSwitch(ctx context.Context, q store.Queryer, o nft.OwnerRef) (*Transition, error) {
	r, err := store.One(ctx, q, "SELECT * FROM engine_switch WHERE owner_kind=? AND owner_id=? AND finished_at IS NULL", o.Kind, o.ID)
	if err != nil {
		return nil, err
	}
	return TransitionRow(r)
}

func (t *Transition) Step(ctx context.Context, q store.Queryer, phase string) error {
	if t == nil || t.ID == "" {
		return store.ErrConflict
	}
	if t.Phase != phase {
		t.Details.Waiting = nil
	}
	now := max(t.Updated+1, time.Now().UnixMilli())
	if e := store.RequireOne(ctx, q, "UPDATE engine_switch SET phase=?,updated_at=?,node_details=? WHERE task_id=? AND phase=? AND finished_at IS NULL", phase, now, encode(t.Details), t.ID, t.Phase); e != nil {
		return e
	}
	t.Updated, t.Phase = now, phase
	return nil
}

func (t *Transition) Note(ctx context.Context, q store.Queryer, node int64, r nft.PlanReceipt, err error) error {
	if t == nil {
		return nil
	}
	result := Row{"nodeId": node, "retired": err == nil}
	resources := []Row{}
	if err == nil || errors.Is(err, ErrDraining) {
		result["ackAt"] = time.Now().UnixMilli()
	}
	if err != nil {
		reason := "UNCONFIRMED"
		switch {
		case errors.Is(err, ErrIdentity):
			reason = "OFFLINE"
		case errors.Is(err, context.DeadlineExceeded):
			reason = "TIMEOUT"
		case errors.Is(err, ErrDraining):
			reason = "ACTIVE_FLOWS_REMAINING"
		}
		for _, it := range r.ResourceResults {
			switch it.Reason {
			case nft.CleanupUsage, nft.CleanupListFailed, nft.CleanupDeleteFailed, nft.ErrCodeReadbackMismatch:
				reason = it.Reason
			}
			if it.Present || it.Reason != "" {
				resources = append(resources, Row{"resourceId": it.ResourceID, "reason": it.Reason, "activeFlows": max(it.ActiveFlows, 0)})
			}
		}
		result["problem"] = reason
		t.Details.Waiting = Row{"nodeId": node, "problem": reason}
	} else if t.Details.Waiting.I("nodeId") == node {
		t.Details.Waiting = nil
	}
	result["resources"] = resources
	t.Details.Nodes[node] = result
	return t.Step(ctx, q, t.Phase)
}

func FinishSwitch(ctx context.Context, q store.Queryer, id, phase string, rev int64) error {
	if id == "" {
		return nil
	}
	now := time.Now().UnixMilli()
	return store.RequireOne(ctx, q, `UPDATE engine_switch SET finished_at=?,updated_at=GREATEST(updated_at+1,?),phase=?,revision=?,node_details=JSON_REMOVE(node_details,'$.goal','$.waiting') WHERE task_id=? AND finished_at IS NULL`, now, now, phase, rev, id)
}

func (t *Transition) View(names map[int64]string, status int64) Row {
	phase := t.Phase
	if !t.Finished && status == -2 {
		phase = "CANCELLING"
	}
	nodes := []Row{}
	for _, id := range slices.Sorted(maps.Keys(t.Details.Nodes)) {
		r := t.Details.Nodes[id].Copy()
		r["nodeName"] = names[id]
		nodes = append(nodes, r)
	}
	view := Row{"phase": phase, "taskId": t.ID, "target": t.Target, "pending": !t.Finished, "startedAt": t.Started, "updatedAt": t.Updated, "revision": t.Revision, "nodes": nodes}
	if waiting := t.Details.Waiting; waiting != nil && !t.Finished {
		view["waiting"] = Row{"nodeId": waiting.I("nodeId"), "problem": waiting.S("problem"), "nodeName": names[waiting.I("nodeId")]}
	}
	return view
}
