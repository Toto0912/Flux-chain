package permission

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
	"strings"
)

// A rule may have several entries or generations at one node. One signed
// command covers all of them. Never infer eligibility from the selected
// engine; the user wallet and settlement cursors span every generation.
type ModeNode struct {
	Site   wire.Site    `json:"site"`
	Scopes []wire.Scope `json:"scopes"`
	Fence  int64        `json:"fence,omitempty"`
}
type ModeRule struct {
	Running     bool       `json:"running,omitempty"`
	Owner       wire.Owner `json:"owner"`
	Name        string     `json:"name"`
	UserID      int64      `json:"userId"`
	UserName    string     `json:"userName,omitempty"`
	From        string     `json:"from"`
	Epoch       int64      `json:"epoch"`
	PolicyEpoch int64      `json:"policyEpoch"`
	Intent      string     `json:"intent"`
	Nodes       []ModeNode `json:"nodes"`
	Draining    int        `json:"draining"`
	Pending     int        `json:"pending"`
}

// NodeAddresses is the reviewed configuration. DNS and public NAT are
// checked by the operator. Direct interface bindings are checked on site.
type NodeAddresses struct {
	Entry string `json:"entry"`
	Peer  string `json:"peer"`
	Local string `json:"local,omitempty"`
	Exit  string `json:"exit,omitempty"`
}

// Replacement freezes the entire dependency set of one physical node.
// It does not change a rule's run mode or original enablement intent.
type Replacement struct {
	Addresses  NodeAddresses `json:"addresses"`
	Direct     []string      `json:"direct,omitempty"`
	NodeID     int64         `json:"nodeId"`
	Previous   string        `json:"previous"`
	RetiredAt  int64         `json:"retiredAt,omitempty"`
	RetiredBy  int64         `json:"retiredBy,omitempty"`
	Next       string        `json:"next,omitempty"`
	ApprovedAt int64         `json:"approvedAt,omitempty"`
	ApprovedBy int64         `json:"approvedBy,omitempty"`
}

type ModePlan struct {
	Replacement *Replacement `json:"replacement,omitempty"`
	Stamp       string       `json:"stamp"`
	To          string       `json:"to"`
	Rules       []ModeRule   `json:"rules"`
}
type Maintenance struct {
	ID    string   `json:"id"`
	Actor int64    `json:"actor"`
	Phase string   `json:"phase"`
	Plan  ModePlan `json:"plan"`
	At    int64    `json:"at"`
}

const (
	Freezing   = "freezing"
	Preparing  = "preparing"
	Committing = "committing"
	Frozen     = "frozen"
	Releasing  = "releasing"
	Checking   = "checking"
	Completed  = "completed"
	Retiring   = "retiring"
	Retired    = "retired"
	Pairing    = "pairing"
	Restoring  = "restoring"
)

func ReviewMode(ctx context.Context, q store.Queryer, owners []wire.Owner, to string) (ModePlan, error) {
	return reviewMode(ctx, q, owners, to, nil)
}

func ReviewReplacement(ctx context.Context, q store.Queryer, owners []wire.Owner, host Replacement) (ModePlan, error) {
	if host.NodeID <= 0 || host.Previous == "" || host.Next != "" || host.Addresses.Entry == "" || host.Addresses.Peer == "" {
		return ModePlan{}, wire.ErrInvalid
	}
	return reviewMode(ctx, q, owners, "", &host)
}

func reviewMode(ctx context.Context, q store.Queryer, owners []wire.Owner, to string, move *Replacement) (ModePlan, error) {
	out := ModePlan{To: to, Replacement: move}
	if move == nil && to != wire.Online && to != wire.Autonomous || len(owners) == 0 {
		return out, wire.ErrInvalid
	}
	keys := slices.Clone(owners)
	slices.SortFunc(keys, func(a, b wire.Owner) int { return strings.Compare(a.Key(), b.Key()) })
	_, locked := q.(*sql.Tx)
	lock := ""
	if locked {
		lock = " FOR UPDATE"
	}
	changed := false
	for i, o := range keys {
		if !o.Valid() || i > 0 && o == keys[i-1] {
			return out, wire.ErrInvalid
		}
		main, e := store.One(ctx, q, "SELECT id,name,user_id,status,policy_epoch,(SELECT u.user FROM user u WHERE u.id=r.user_id) AS account_name FROM "+Table(o.OwnerKind)+" r WHERE id=?"+lock, o.OwnerID)
		if e != nil {
			return out, e
		}
		it, e := store.One(ctx, q, "SELECT * FROM rule_intent WHERE owner_kind=? AND owner_id=?"+lock, o.OwnerKind, o.OwnerID)
		if e != nil {
			return out, e
		}
		if main.I("policy_epoch") != it.I("policy_epoch") || main.I("status") == -3 || it.S("scope_ref") != "" || it.S("intent") == Deleted {
			return out, store.ErrConflict
		}
		if move != nil && (main.I("status") != 0 && main.I("status") != 1 || main.I("status") == 1 && it.S("intent") != Enabled) {
			return out, wire.ErrReconcile
		}
		goal := ModeRule{Running: move != nil && main.I("status") == 1, Owner: o, Name: main.S("name"), UserName: main.S("account_name"), UserID: main.I("user_id"), Epoch: it.I("mode_epoch") + 1, PolicyEpoch: it.I("policy_epoch"), Intent: it.S("intent")}
		ts, e := Targets(ctx, q, o)
		if e != nil {
			return out, e
		}
		involved := false
		for _, t := range ts {
			if t.UserID != goal.UserID {
				return out, wire.ErrConflict
			}
			switch t.Purpose {
			case "drain":
				goal.Draining++
			case "current":
				if t.ModeEpoch != goal.Epoch-1 || goal.From != "" && goal.From != t.Mode {
					return out, wire.ErrConflict
				}
				goal.From = t.Mode
			default:
				return out, wire.ErrReconcile
			}
			site := t.Scope.Object.Site
			if move != nil && site.NodeID == move.NodeID {
				if site.InstanceID != move.Previous {
					return out, wire.ErrConflict
				}
				involved = true
			}
			last := len(goal.Nodes) - 1
			if last < 0 || goal.Nodes[last].Site != site {
				goal.Nodes = append(goal.Nodes, ModeNode{Site: site})
				last++
			}
			goal.Nodes[last].Scopes = append(goal.Nodes[last].Scopes, t.Scope)
		}
		if goal.From == "" || move != nil && !involved {
			return out, wire.ErrReconcile
		}
		changed = changed || goal.From != to
		for k := range goal.Nodes {
			n := &goal.Nodes[k]
			slices.SortFunc(n.Scopes, func(a, b wire.Scope) int { return strings.Compare(a.Key(), b.Key()) })
		}
		pending, e := store.Scalar(ctx, q, "SELECT COUNT(*) FROM meter_stream WHERE owner_kind=? AND owner_id=? AND state NOT IN ('ended','active')", o.OwnerKind, o.OwnerID)
		if e != nil {
			return out, e
		}
		goal.Pending = int(pending)
		out.Rules = append(out.Rules, goal)
	}
	if !changed {
		return out, wire.ErrInvalid
	}
	out.Stamp = wire.Fingerprint("mode-review", out)
	return out, nil
}

func BeginMode(ctx context.Context, tx *sql.Tx, actor int64, owners []wire.Owner, to, stamp string, at int64) (Maintenance, error) {
	var m Maintenance
	if actor <= 0 || stamp == "" {
		return m, wire.ErrInvalid
	}
	id := wire.Fingerprint("mode-request", []any{actor, stamp})
	prior, e := loadMode(ctx, tx, id, false)
	if e == nil {
		return prior, nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return m, e
	}
	p, e := ReviewMode(ctx, tx, owners, to)
	if e != nil {
		return m, e
	}
	return beginPlan(ctx, tx, actor, id, p, stamp, at)
}

func BeginReplacement(ctx context.Context, tx *sql.Tx, actor int64, p ModePlan, stamp string, at int64) (Maintenance, error) {
	if actor <= 0 || p.Replacement == nil || stamp == "" || len(p.Rules) == 0 {
		return Maintenance{}, wire.ErrInvalid
	}
	return beginPlan(ctx, tx, actor, wire.Fingerprint("replace-request", []any{actor, stamp}), p, stamp, at)
}

func beginPlan(ctx context.Context, tx *sql.Tx, actor int64, id string, p ModePlan, stamp string, at int64) (Maintenance, error) {
	m := Maintenance{ID: id, Actor: actor, Phase: Preparing, Plan: p, At: at}
	if stamp != p.Stamp {
		return m, store.ErrConflict
	}
	var node int64
	if p.Replacement != nil {
		m.Phase = Retiring
		node = p.Replacement.NodeID
	} else if p.To == wire.Online {
		m.Phase = Freezing
	}
	for i := range m.Plan.Rules {
		rule := &m.Plan.Rules[i]
		o := rule.Owner
		var e error
		if e = store.RequireOne(ctx, tx, "UPDATE rule_intent SET scope_ref=? WHERE owner_kind=? AND owner_id=? AND scope_ref IS NULL AND mode_epoch=?", id, o.OwnerKind, o.OwnerID, rule.Epoch-1); e != nil {
			return m, e
		}
		if p.Replacement != nil {
			// Suppress normal repair/probing while the installed generation
			// is being closed. A later pause or revocation still wins via intent.
			if _, e = tx.ExecContext(ctx, "UPDATE "+Table(o.OwnerKind)+" SET status=0,updated_time=GREATEST(updated_time+1,?) WHERE id=?", at, o.OwnerID); e != nil {
				return m, e
			}
		} else if p.To != wire.Online {
			continue
		}
		if e = billing.QueueDecision(ctx, tx, o.OwnerKind, o.OwnerID, "maintenance", true, at); e != nil {
			return m, e
		}
		for j := range rule.Nodes {
			n := &rule.Nodes[j]
			n.Fence, e = store.Scalar(ctx, tx, "SELECT deny_rev FROM node_authority_sync WHERE node_id=? AND scope_kind=? AND scope_id=?", n.Site.NodeID, o.OwnerKind, o.OwnerID)
			if e != nil {
				return m, e
			}
			if n.Fence <= 0 {
				return m, wire.ErrReconcile
			}
		}
	}
	plan := control.Plan{ID: m.ID, Purpose: "mode", Digest: wire.Fingerprint("mode-plan", m.Plan)}
	for _, rule := range m.Plan.Rules {
		if m.Plan.Replacement != nil || m.Plan.To == wire.Online {
			stops, e := control.Stops(ctx, tx, rule.Owner)
			if e != nil {
				return m, e
			}
			plan.Members = append(plan.Members, stops...)
		}
		for _, n := range rule.Nodes {
			cmd := m.nodeCommand(rule, n, wire.PrepareMode)
			plan.Members = append(plan.Members, control.Allow(cmd.Scope, cmd.Step.OpID, wire.PrepareMode, wire.CommitMode, wire.ReleaseMode))
			if m.Plan.Replacement != nil {
				for _, s := range n.Scopes {
					plan.Members = append(plan.Members, control.Allow(s, wire.Fingerprint("replace-retire", []any{m.ID, s.Key()}), "retire"))
				}
			}
		}
	}
	if _, e := control.BeginIntent(ctx, tx, plan, at); e != nil {
		return m, e
	}
	_, e := tx.ExecContext(ctx, "INSERT INTO operation_request(actor_id,kind,request_id,digest,result_id,created_at,stage,detail,updated_at) VALUES(?,'mode',?,?,?,?,?,?,?)", actor, id, wire.Fingerprint("mode-plan", m.Plan), node, at, m.Phase, jsonText(m.Plan), at)
	return m, e
}

func loadMode(ctx context.Context, q store.Queryer, id string, lock bool) (Maintenance, error) {
	var m Maintenance
	stmt := "SELECT * FROM operation_request WHERE kind='mode' AND request_id=?"
	if lock {
		stmt += " FOR UPDATE"
	}
	row, e := store.One(ctx, q, stmt, id)
	if e != nil {
		return m, e
	}
	if e = json.Unmarshal([]byte(row.S("detail")), &m.Plan); e != nil || len(m.Plan.Rules) == 0 || wire.Fingerprint("mode-plan", m.Plan) != row.S("digest") {
		return m, wire.ErrConflict
	}
	m.ID, m.Actor, m.Phase, m.At = id, row.I("actor_id"), row.S("stage"), row.I("updated_at")
	return m, nil
}
func ModeStatus(ctx context.Context, q store.Queryer, id string) (Maintenance, error) {
	return loadMode(ctx, q, id, false)
}

func (m Maintenance) advance(ctx context.Context, tx *sql.Tx, to string, at int64) error {
	var affected []wire.Site
	for _, v := range m.Plan.Rules {
		for _, n := range v.Nodes {
			affected = append(affected, n.Site)
		}
	}
	if err := control.ChangedSites(ctx, tx, affected); err != nil {
		return err
	}
	return store.RequireOne(ctx, tx, "UPDATE operation_request SET stage=?,updated_at=? WHERE actor_id=? AND kind='mode' AND request_id=? AND stage=?", to, at, m.Actor, m.ID, m.Phase)
}

// AdvanceReplacement binds each decision to the same plan and predecessor.
// An old dialog or a delayed worker cannot overwrite a newer host identity.
func (m Maintenance) AdvanceReplacement(ctx context.Context, tx *sql.Tx, next string, at int64) error {
	v := m.Plan.Replacement
	if v == nil {
		return wire.ErrInvalid
	}
	switch m.Phase {
	case Retiring:
		if next != Retired {
			return wire.ErrInvalid
		}
	case Retired:
		if next != Pairing || v.RetiredAt == 0 || v.RetiredBy <= 0 {
			return wire.ErrInvalid
		}
	case Pairing:
		if next != Restoring || v.Next == "" || v.Next == v.Previous || v.ApprovedAt == 0 || v.ApprovedBy <= 0 {
			return wire.ErrInvalid
		}
	case Restoring:
		if next != Completed {
			return wire.ErrInvalid
		}
	default:
		return wire.ErrRestricted
	}
	return store.RequireOne(ctx, tx, "UPDATE operation_request SET detail=?,digest=?,stage=?,updated_at=? WHERE actor_id=? AND kind='mode' AND request_id=? AND stage=? AND result_id=?", jsonText(m.Plan), wire.Fingerprint("mode-plan", m.Plan), next, at, m.Actor, m.ID, m.Phase, v.NodeID)
}
func ReleaseMode(ctx context.Context, tx *sql.Tx, id, stamp string, at int64) error {
	m, e := loadMode(ctx, tx, id, true)
	if e != nil {
		return e
	}
	if m.Plan.Stamp != stamp || m.Plan.To != wire.Online {
		return wire.ErrConflict
	}
	if m.Phase == Releasing || m.Phase == Checking || m.Phase == Completed {
		return nil
	}
	if m.Phase != Frozen {
		return wire.ErrRestricted
	}
	return m.advance(ctx, tx, Releasing, at)
}

// Editable is called under the business row lock before reserving ports or
// creating a candidate. Stricter actions bypass it and retain the freeze.
func Editable(ctx context.Context, q store.Queryer, o wire.Owner) error {
	it, e := ReadIntent(ctx, q, o)
	if e != nil {
		return e
	}
	if it.S("scope_ref") != "" {
		return wire.ErrRestricted
	}
	return nil
}
func PublicationMode(ctx context.Context, q store.Queryer, o wire.Owner, fallback string) (string, int64, error) {
	it, e := ReadIntent(ctx, q, o)
	if e != nil {
		return "", 0, e
	}
	if it.S("scope_ref") != "" {
		return "", 0, wire.ErrRestricted
	}
	mode := it.S("run_mode")
	if mode == "default" {
		mode = fallback
	}
	if mode != wire.Online && mode != wire.Autonomous || it.I("mode_epoch") < 1 {
		return "", 0, wire.ErrConflict
	}
	return mode, it.I("mode_epoch"), nil
}
