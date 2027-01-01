package cutover

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/Toto0912/Flux-chain/shared/handoff"
	"slices"
	"strconv"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type Ceiling struct {
	Configuration string
	Policy        int64
	Publication   string
	Enabled       bool
	Revision      int64
	Engine        string
	Members       []int64
}
type Completion struct {
	Deployment                              string
	Batch, Build, Plan, Installation, Flows string
	Participants                            map[string]string
	Approved                                map[string]Ceiling
}
type Narrowed struct {
	Revision              int64
	StopProof, FinalProof string
}

func (v Completion) ID() string   { return Fingerprint(v) }
func participant(id int64) string { return "node/" + strconv.FormatInt(id, 10) }
func freezeScope(r *Record, flows string) (Completion, error) {
	v := Completion{Batch: r.Batch, Build: store.BuildID, Plan: r.Plan, Installation: r.Installation, Flows: flows, Participants: map[string]string{"panel": r.Installation}, Approved: map[string]Ceiling{}}
	if !wire.ValidBatch(flows) || r.Installation == "" || r.Plan == "" || r.Authorized == 0 || r.Phase != Taking || r.Backup == "" {
		return v, ErrScope
	}
	if r.Origin != nil {
		if len(r.Onsite) != len(r.Origin.Stopped) || len(r.Nodes)+1 != len(r.Onsite) {
			return v, ErrScope
		}
		v.Deployment = handoff.Hash([]any{r.Origin, r.Onsite})
	}
	for id, n := range r.Nodes {
		if id < 1 || n.Instance == "" || !n.Admitted {
			return v, ErrScope
		}
		v.Participants[participant(id)] = n.Instance
	}
	for key, g := range r.Groups {
		if g.Step != "verified" || g.Issue != "" {
			return v, ErrScope
		}
		ids := slices.Clone(g.Nodes)
		slices.Sort(ids)
		for i, id := range ids {
			if v.Participants[participant(id)] == "" || i > 0 && id == ids[i-1] {
				return v, ErrScope
			}
		}
		v.Approved[key] = Ceiling{Configuration: g.Configuration, Policy: g.Policy, Publication: g.Publication, Enabled: g.Enabled, Revision: g.Revision, Engine: g.Engine, Members: ids}
	}
	return v, nil
}

// Decide never changes activation state. Session IDs and lease observations
// can change while all participants retain the same immutable decision.
func (r *Record) Decide(flows, review string, now int64) error {
	if r.Decision != nil {
		if flows != r.Decision.Flows {
			return ErrScope
		}
		return r.CheckScope()
	}
	v, e := freezeScope(r, flows)
	if e != nil || review == "" || now <= 0 {
		return ErrScope
	}
	r.Decision = &v
	r.Decided = now
	r.Evidence = append(r.Evidence, Approval{At: now, Review: review, Flows: flows})
	return nil
}
func (r Record) CheckScope() error {
	if len(r.Held) > 0 {
		return ErrScope
	}
	if r.Decision == nil {
		return ErrScope
	}
	base := *r.Decision
	cur, e := freezeScope(&r, base.Flows)
	if e != nil {
		return e
	}
	for k, n := range r.Narrow {
		old, ok := base.Approved[k]
		v, found := cur.Approved[k]
		if !ok || !found || !old.Enabled || v.Enabled || n.Revision <= old.Policy || n.Revision != v.Policy || v.Publication != old.Publication || n.StopProof == "" || n.FinalProof == "" {
			return ErrScope
		}
		v.Enabled = old.Enabled
		v.Policy = old.Policy
		cur.Approved[k] = v
	}
	if cur.ID() != base.ID() {
		return ErrScope
	}
	return nil
}
func (r Record) accepts(c wire.LocalCommit) bool {
	want := r.expected(c.Participant)
	return r.Decision != nil && r.Phase == Taking && c.Batch == r.Batch && c.DecisionDigest == want.Scope &&
		c.Participant != "" && c.InstanceID != "" && c.InstanceID == r.Decision.Participants[c.Participant] &&
		(r.Origin == nil || handoff.Digest(c.RecordDigest)) && c.RunningVersion == r.Decision.Build && c.Committed && c.VerifiedAt >= want.Since
}
func (r Record) Pending(receipts []wire.LocalCommit) ([]string, error) {
	if r.Decision == nil {
		return nil, ErrScope
	}
	seen := map[string]bool{}
	for _, c := range receipts {
		if !r.accepts(c) || seen[c.Participant] {
			return nil, fmt.Errorf("%w: %s", ErrScope, c.Participant)
		}
		seen[c.Participant] = true
	}
	var missing []string
	for k := range r.Decision.Participants {
		if !seen[k] || slices.Contains(r.Held.Roles(), k) {
			missing = append(missing, k)
		}
	}
	slices.Sort(missing)
	return missing, nil
}
func (r Record) Commit(ctx context.Context, db *store.DB, c wire.LocalCommit) error {
	if !r.accepts(c) || slices.Contains(r.Held.Roles(), c.Participant) {
		return ErrScope
	}
	return db.Tx(ctx, func(tx *sql.Tx) error {
		body, e := json.Marshal(c)
		if e != nil {
			return e
		}
		_, e = store.Insert(ctx, tx, "takeover_commit", store.Row{"batch": c.Batch, "decision_digest": c.DecisionDigest, "participant": c.Participant, "instance_id": c.InstanceID, "receipt": string(body), "verified_at": c.VerifiedAt})
		if !store.Duplicate(e) {
			return e
		}
		stored, e := store.One(ctx, tx, "SELECT receipt FROM takeover_commit WHERE batch=? AND decision_digest=? AND participant=? FOR UPDATE", c.Batch, c.DecisionDigest, c.Participant)
		if e != nil || stored.S("receipt") != string(body) {
			return ErrScope
		}
		return nil
	})
}
func (r Record) Commits(ctx context.Context, q store.Queryer) ([]wire.LocalCommit, error) {
	if r.Decision == nil {
		return nil, ErrScope
	}
	rows, e := store.Rows(ctx, q, "SELECT * FROM takeover_commit WHERE batch=? ORDER BY participant,decision_digest", r.Batch)
	if e != nil {
		return nil, e
	}
	var out []wire.LocalCommit
	for _, v := range rows {
		p, digest := v.S("participant"), v.S("decision_digest")
		if digest != r.expected(p).Scope {
			if !r.superseded(p, digest) || r.Decision.Participants[p] == "" {
				return nil, ErrScope
			}
			continue
		}
		var c wire.LocalCommit
		if wire.Strict([]byte(v.S("receipt")), &c) != nil || c.DecisionDigest != digest || c.Participant != v.S("participant") || c.InstanceID != v.S("instance_id") || c.VerifiedAt != v.I("verified_at") || !r.accepts(c) {
			return nil, ErrScope
		}
		out = append(out, c)
	}
	return out, nil
}
func (r *Record) Complete(receipts []wire.LocalCommit, observed string, now int64) error {
	if r.CheckScope() != nil || observed != r.LiveDigest() || r.Decided <= 0 || now < r.Decided {
		return ErrScope
	}
	pending, e := r.Pending(receipts)
	if e != nil || len(pending) != 0 {
		return ErrScope
	}
	r.ReceiptHash = Fingerprint(receipts)
	r.Completed = now
	r.Phase = Active
	return nil
}
func (r Record) LiveDigest() string {
	return Fingerprint([]any{r.Decision, r.Nodes, r.Groups, r.Narrow, r.Phase, r.Held, r.Rechecks})
}
