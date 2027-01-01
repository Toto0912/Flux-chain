// Package control owns the short transactions that give a business plan
// an identity. No node RPC, balance calculation or configuration rendering
// takes place while the allocator is locked.
package control

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type Member struct {
	Scope   wire.Scope
	Op      string
	Actions []string
	Until   int64 `json:",omitempty"`
	// An engine token and the final digest are not authority to execute.
	// A provisional slot must be bound exactly once before it can be used.
	Provisional bool `json:",omitempty"`
}

func Allow(s wire.Scope, op string, actions ...string) Member {
	return Member{Scope: s, Op: op, Actions: slices.Clone(actions)}
}

type Plan struct {
	ID, Purpose, Digest string
	Owner               wire.Owner
	Members             []Member
}

func key(s wire.Scope) string { return wire.Fingerprint("authority-key", s.Key()) }
func text(value any) string   { v, _ := json.Marshal(value); return string(v) }
func compare(a, b Member) int {
	if i := cmp.Compare(a.Scope.Object.Site.Key(), b.Scope.Object.Site.Key()); i != 0 {
		return i
	}
	if i := cmp.Compare(a.Scope.Slot(), b.Scope.Slot()); i != 0 {
		return i
	}
	return cmp.Compare(a.Op, b.Op)
}
func normalize(p *Plan) error {
	if p.ID == "" || len(p.ID) > 96 || p.Purpose == "" || !wire.IsDigest(p.Digest) || len(p.Members) == 0 {
		return wire.ErrInvalid
	}
	m := slices.Clone(p.Members)
	slices.SortFunc(m, compare)
	p.Members = nil
	for _, v := range m {
		s := v.Scope
		if len(v.Actions) == 0 || len(v.Op) > 96 || v.Op == "" || !s.Owner.Valid() || !s.Object.Site.Valid() || s.Object.Generation <= 0 || s.Object.ResourceID == "" || s.Object.Port <= 0 || (!v.Provisional && !s.Valid()) {
			return wire.ErrInvalid
		}
		if p.Owner.Valid() && s.Owner != p.Owner {
			return wire.ErrConflict
		}
		v.Actions = slices.Clone(v.Actions)
		if n := len(p.Members); n > 0 && compare(p.Members[n-1], v) == 0 {
			prior := p.Members[n-1]
			if v.Scope != prior.Scope || v.Provisional != prior.Provisional || v.Until != prior.Until {
				return wire.ErrConflict
			}
			p.Members = p.Members[:n-1]
			v.Actions = append(v.Actions, prior.Actions...)
		}
		slices.Sort(v.Actions)
		v.Actions = slices.Compact(v.Actions)
		p.Members = append(p.Members, v)
	}
	return nil
}

func siteRow(r store.Row, s wire.Site) bool {
	return r.S("installation") == s.InstallationID && r.S("installation_key") == store.InstallationKey(s.InstallationID) && r.I("node_id") == s.NodeID && r.S("site_key") == s.Key() && r.S("instance_id") == s.InstanceID
}
func Progress(ctx context.Context, q store.Queryer, s wire.Site, lock bool) (store.Row, error) {
	stmt := "SELECT * FROM authority_reclaim WHERE site_key=?"
	if lock {
		stmt += " FOR UPDATE"
	}
	r, e := store.One(ctx, q, stmt, s.Key())
	if e != nil {
		return nil, e
	}
	if !siteRow(r, s) {
		return nil, wire.ErrConflict
	}
	return r, nil
}
func enroll(ctx context.Context, tx *sql.Tx, c *store.Counter, s wire.Site) error {
	if c.Installation != s.InstallationID {
		return wire.ErrConflict
	}
	if _, err := Progress(ctx, tx, s, true); errors.Is(err, sql.ErrNoRows) {
		// Encountering a missing registered site is never a bootstrap signal.
		n, e := store.Scalar(ctx, tx, "SELECT COUNT(*) FROM authority_reclaim WHERE installation_key=?", store.InstallationKey(c.Installation))
		if e != nil {
			return e
		}
		if n != c.Sites {
			return wire.ErrReconcile
		}
		c.Sites++
		_, e = tx.ExecContext(ctx, `INSERT INTO authority_reclaim(site_key,installation_key,installation,node_id,instance_id) VALUES(?,?,?,?,?)`, s.Key(), store.InstallationKey(c.Installation), c.Installation, s.NodeID, s.InstanceID)
		return e
	} else if err != nil {
		return err
	}
	return Changed(ctx, tx, s)
}
func Changed(ctx context.Context, tx *sql.Tx, s wire.Site) error {
	return store.RequireOne(ctx, tx, "UPDATE authority_reclaim SET ref_rev=ref_rev+1,next_check=0 WHERE site_key=? AND instance_id=? AND node_id=?", s.Key(), s.InstanceID, s.NodeID)
}

// BeginIntent is called only by the transaction declaring a new business
// decision. A duplicate can read the existing binding; it cannot add members.
func BeginIntent(ctx context.Context, tx *sql.Tx, p Plan, at int64) (wire.Root, error) {
	var ref wire.Root
	if e := normalize(&p); e != nil {
		return ref, e
	}
	id := p.Members[0].Scope.Object.Site.InstallationID
	ik := store.InstallationKey(id)
	digest := wire.Fingerprint("root-plan", []any{id, p})
	c, e := store.Allocation(ctx, tx, true)
	if e != nil {
		return ref, e
	}
	if c.Installation != id {
		return ref, wire.ErrConflict
	}
	row, e := store.One(ctx, tx, "SELECT op_seq,root_digest FROM authority_operation WHERE installation_key=? AND root_id=? FOR UPDATE", ik, p.ID)
	if e == nil {
		if row.S("root_digest") != digest || row.I("op_seq") > c.Last {
			return ref, wire.ErrConflict
		}
		return wire.Root{OpSeq: row.I("op_seq"), RootDigest: digest}, nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return ref, e
	}
	ref.RootDigest = digest
	if ref.OpSeq, e = c.Next(); e != nil {
		return ref, e
	}
	_, e = tx.ExecContext(ctx, `INSERT INTO authority_operation(installation_key,op_seq,root_id,root_digest,owner_kind,owner_id,purpose,plan_digest,updated_at) VALUES(?,?,?,?,?,?,?,?,?)`, ik, ref.OpSeq, p.ID, digest, p.Owner.OwnerKind, p.Owner.OwnerID, p.Purpose, p.Digest, at)
	if e != nil {
		return ref, e
	}
	var prev wire.Site
	for _, m := range p.Members {
		s := m.Scope
		site := s.Object.Site
		if site != prev {
			if e = enroll(ctx, tx, &c, site); e != nil {
				return ref, e
			}
			prev = site
		}
		var binding, intent any
		if !m.Provisional {
			binding = key(s)
			intent = wire.IntentID(m.Op, s)
		}
		_, e = tx.ExecContext(ctx, `INSERT INTO authority_member(installation_key,op_seq,site_key,slot_key,op_id,scope_key,generation,intent_digest,plan,updated_at)
 VALUES(?,?,?,?,?,?,?,?,?,?)`, ik, ref.OpSeq, site.Key(), s.Slot(), m.Op, binding, s.Object.Generation, intent, text(m), at)
		if e != nil {
			return ref, e
		}
	}
	if p.Purpose == "create" {
		if p.Owner.OwnerKind == "forward" {
			c.Forward = max(c.Forward, p.Owner.OwnerID)
		} else {
			c.Chain = max(c.Chain, p.Owner.OwnerID)
		}
	}
	return ref, c.Save(ctx, tx)
}

func Lookup(ctx context.Context, q store.Queryer, id string) (wire.Root, error) {
	row, e := store.One(ctx, q, "SELECT op_seq,root_digest FROM authority_operation WHERE installation_key=(SELECT installation_key FROM authority_counter) AND root_id=?", id)
	if e != nil {
		return wire.Root{}, e
	}
	r := wire.Root{OpSeq: row.I("op_seq"), RootDigest: row.S("root_digest")}
	if !r.Valid() {
		return wire.Root{}, wire.ErrReconcile
	}
	return r, nil
}

func member(ctx context.Context, q store.Queryer, s wire.Scope, op string, lock bool) (Member, wire.Root, error) {
	var m Member
	var r wire.Root
	stmt := `SELECT a.root_digest,m.* FROM authority_member m JOIN authority_operation a USING(installation_key,op_seq) WHERE m.site_key=? AND m.op_id=? AND m.slot_key=?`
	if lock {
		stmt += " FOR UPDATE"
	}
	v, e := store.One(ctx, q, stmt, s.Object.Site.Key(), op, s.Slot())
	if e != nil {
		return m, r, e
	}
	r = wire.Root{OpSeq: v.I("op_seq"), RootDigest: v.S("root_digest")}
	if !r.Valid() || v.S("installation_key") != store.InstallationKey(s.Object.Site.InstallationID) || wire.Strict([]byte(v.S("plan")), &m) != nil || m.Op != op || m.Scope.Slot() != s.Slot() ||
		v.I("generation") != s.Object.Generation || (!m.Provisional && (v.S("scope_key") != key(s) || v.S("intent_digest") != wire.IntentID(op, m.Scope))) {
		return m, r, wire.ErrConflict
	}
	return m, r, nil
}

// BindToken can only narrow a declared slot. It cannot add sites, members,
// generations or actions. It is also used for a predeclared rollback route.
func BindToken(ctx context.Context, tx *sql.Tx, s wire.Scope, op string, want wire.Root) error {
	m, r, e := member(ctx, tx, s, op, true)
	if e != nil {
		return e
	}
	if r != want || !s.Valid() {
		return wire.ErrConflict
	}
	if !m.Provisional {
		if m.Scope != s {
			return wire.ErrConflict
		}
		return nil
	}
	if m.Scope.Object.Token != "" && m.Scope.Object.Token != s.Object.Token || m.Scope.PolicyEpoch != 0 && s.PolicyEpoch != m.Scope.PolicyEpoch || m.Scope.PathRev > 0 && s.PathRev != m.Scope.PathRev {
		return wire.ErrConflict
	}
	m.Scope = s
	m.Provisional = false
	if _, e = Progress(ctx, tx, s.Object.Site, true); e != nil {
		return e
	}
	if e = store.RequireOne(ctx, tx, `UPDATE authority_member SET plan=?,scope_key=?,intent_digest=? WHERE site_key=? AND op_seq=? AND op_id=? AND slot_key=? AND scope_key IS NULL`, text(m), key(s), wire.IntentID(op, s), s.Object.Site.Key(), r.OpSeq, op, s.Slot()); e != nil {
		return e
	}
	return Changed(ctx, tx, s.Object.Site)
}

// ResumeIntent never allocates, repairs a missing row or expands a plan.
// A policy increase may narrow a running physical member without redeployment.
func ResumeIntent(ctx context.Context, q store.Queryer, s wire.Scope, op, action string) (wire.Root, error) {
	m, root, e := member(ctx, q, s, op, false)
	if e != nil {
		return wire.Root{}, e
	}
	if m.Provisional || m.Scope.Object != s.Object || m.Scope.Owner != s.Owner || m.Scope.ConfigDigest != s.ConfigDigest || m.Scope.PathRev != s.PathRev || m.Scope.MemberDigest != s.MemberDigest || m.Scope.PolicyEpoch > s.PolicyEpoch || !slices.Contains(m.Actions, action) {
		return wire.Root{}, wire.ErrConflict
	}
	return root, nil
}

func BindCommand(ctx context.Context, q store.Queryer, c *wire.ResourceCommand) error {
	if !c.Valid() {
		return wire.ErrInvalid
	}
	if c.Step.Action == "inspect" {
		if c.Step.Bound() {
			return nil
		}
		return wire.ErrInvalid
	}
	root, e := ResumeIntent(ctx, q, c.Scope, c.Step.OpID, c.Step.Action)
	// A local, unsigned draft uses the common physical hold ID. Prefer
	// its exact registration on an existing installation. Only a missing
	// slot may resolve to the path-specific child declared by a new plan.
	// Bound commands, mismatches and database errors must never be remapped.
	if errors.Is(e, sql.ErrNoRows) && c.Step.Root == (wire.Root{}) {
		if parent, ok := strings.CutPrefix(c.Step.OpID, "close-"); ok && parent != "" {
			id := CloseID(c.Scope, parent)
			if id != c.Step.OpID && (c.Step.Action == "hold" || c.Step.Action == "release" || c.Step.Action == "retire") {
				root, e = ResumeIntent(ctx, q, c.Scope, id, c.Step.Action)
				if e == nil {
					c.Sign(id, c.Step.Action, c.Step.StepID)
				}
			}
		}
	}
	if e != nil {
		return e
	}
	if c.Step.Root != (wire.Root{}) && c.Step.Root != root {
		return wire.ErrConflict
	}
	c.Step = c.Step.Bind(root, c.Scope, c.Payload())
	return nil
}

// When several participants change, follow the same order as BeginIntent.
func ChangedSites(ctx context.Context, tx *sql.Tx, sites []wire.Site) error {
	slices.SortFunc(sites, func(a, b wire.Site) int { return strings.Compare(a.Key(), b.Key()) })
	for _, s := range slices.Compact(sites) {
		if e := Changed(ctx, tx, s); e != nil {
			return e
		}
	}
	return nil
}

// A receipt for one deployment may release the last reference held by
// another participant. Use one repeatable lock order for the entire owner.
func OwnerChanged(ctx context.Context, tx *sql.Tx, kind string, id int64) error {
	rows, e := store.Rows(ctx, tx, `SELECT DISTINCT r.installation,r.instance_id,r.node_id
 FROM resource_authority a JOIN authority_reclaim r ON r.node_id=a.node_id AND r.instance_id=BINARY a.instance_id
 WHERE a.owner_kind=? AND a.owner_id=?`, kind, id)
	if e != nil {
		return e
	}
	var sites []wire.Site
	for _, v := range rows {
		sites = append(sites, wire.Site{InstallationID: v.S("installation"), NodeID: v.I("node_id"), InstanceID: v.S("instance_id")})
	}
	return ChangedSites(ctx, tx, sites)
}
