package control

import (
	"context"
	"encoding/json"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Registration is a projection of the original plan. Busy describes a
// durable recovery entry, never a guess based on how long a task took.
type Registration struct {
	Member
	Root        wire.Root
	ID, Purpose string
	Busy        bool
	At          int64
}

func (r Registration) Step(action string) wire.Step {
	return wire.Step{Root: r.Root, OpID: r.Op, IntentDigest: wire.IntentID(r.Op, r.Scope), Action: action}
}

// All reads including the installation counter belong to the same
// consistent snapshot. The list is local to one physical instance.
func Registrations(ctx context.Context, q store.Queryer, s wire.Site, high int64) ([]Registration, error) {
	rows, e := store.Rows(ctx, q, `SELECT m.*,a.root_id,a.root_digest,a.purpose,a.owner_kind,a.owner_id,
 IF(a.purpose='mode',EXISTS(SELECT 1 FROM operation_request r WHERE r.kind='mode' AND BINARY r.request_id=a.root_id AND r.stage<>'completed'),0) AS maintenance,
 IF(a.owner_kind='forward',EXISTS(SELECT 1 FROM forward_operation f WHERE f.forward_id=a.owner_id AND
  (BINARY f.token=a.root_id OR BINARY f.engine_op_id=a.root_id OR
   BINARY JSON_UNQUOTE(JSON_EXTRACT(IF(JSON_VALID(f.switch_config),f.switch_config,NULL),'$.publication.op'))=a.root_id)),0) AS publishing,
 IF(a.owner_kind='chain',EXISTS(SELECT 1 FROM chain_cleanup j WHERE j.chain_id=a.owner_id AND
  (BINARY JSON_UNQUOTE(JSON_EXTRACT(IF(JSON_VALID(j.previous_config),j.previous_config,NULL),'$.publicationV2.op'))=a.root_id OR
  BINARY JSON_UNQUOTE(JSON_EXTRACT(IF(JSON_VALID(j.previous_config),j.previous_config,NULL),'$.publicationV2.op'))=m.op_id)),0) AS journal,
 EXISTS(SELECT 1 FROM engine_operation e WHERE e.op_id=CONVERT(a.root_id USING utf8mb4) AND BINARY e.op_id=a.root_id AND e.phase NOT IN ('CONFIRMED','DONE','ROLLED_BACK','FAILED','REJECTED')) AS kernel
 FROM authority_member m FORCE INDEX(idx_member_sweep) LEFT JOIN authority_operation a USING(installation_key,op_seq)
 WHERE m.site_key=? ORDER BY m.op_seq,m.slot_key,m.op_id`, s.Key())
	if e != nil {
		return nil, e
	}
	result := make([]Registration, 0, len(rows))
	for _, v := range rows {
		r := Registration{ID: v.S("root_id"), Purpose: v.S("purpose"), At: v.I("updated_at"), Root: wire.Root{OpSeq: v.I("op_seq"), RootDigest: v.S("root_digest")}, Busy: v.I("publishing")+v.I("journal")+v.I("maintenance")+v.I("kernel") > 0}
		if r.ID == "" || r.Purpose == "" || v.S("installation_key") != store.InstallationKey(s.InstallationID) || r.Root.OpSeq > high || !r.Root.Valid() || wire.Strict([]byte(v.S("plan")), &r.Member) != nil || r.Op != v.S("op_id") || r.Scope.Slot() != v.S("slot_key") || r.Scope.Object.Generation != v.I("generation") || r.Scope.Object.Site != s || len(r.Actions) == 0 {
			return nil, wire.ErrReconcile
		}
		if v.S("owner_kind") != "" && (v.S("owner_kind") != r.Scope.Owner.OwnerKind || v.I("owner_id") != r.Scope.Owner.OwnerID) {
			return nil, wire.ErrConflict
		}
		if r.Provisional {
			if v.S("scope_key") != "" || v.S("intent_digest") != "" {
				return nil, wire.ErrConflict
			}
		} else if !r.Scope.Valid() || key(r.Scope) != v.S("scope_key") || wire.IntentID(r.Op, r.Scope) != v.S("intent_digest") {
			return nil, wire.ErrConflict
		}
		result = append(result, r)
	}
	return result, nil
}

type Decision struct {
	Scope wire.Scope `json:"scope"`
	Step  wire.Step  `json:"step"`
}

func ReadDecision(row store.Row, site wire.Site) (Decision, error) {
	var d Decision
	if json.Unmarshal([]byte(row.S("decision")), &d) != nil || !d.Scope.Valid() || d.Scope.Object.Site != site || d.Step.Action == "inspect" || !d.Step.Valid() || !d.Step.Root.Valid() || d.Step.IntentDigest != wire.IntentID(d.Step.OpID, d.Scope) ||
		row.S("scope_key") != key(d.Scope) || row.S("site_key") != site.Key() || row.S("op_id") != d.Step.OpID || row.I("op_seq") != d.Step.OpSeq || row.S("command_id") != d.Step.CommandID || row.S("digest") != d.Step.Digest || row.S("action") != d.Step.Action || row.I("target_rev") != d.Step.TargetRev {
		return d, wire.ErrConflict
	}
	body := []byte(row.S("decision"))
	switch d.Step.Action {
	case wire.Autonomous, wire.Online, wire.Candidate:
		var a wire.Authority
		if wire.Strict(body, &a) != nil || a.Step.Action != a.Permit.Mode || a.Step.TargetRev != a.Permit.AuthorityRev || !a.Step.Matches(a.Scope, a.Payload()) {
			return d, wire.ErrConflict
		}
	case "restrict":
		var a wire.Restriction
		if wire.Strict(body, &a) != nil || !a.Valid() {
			return d, wire.ErrConflict
		}
	default:
		var a wire.ResourceCommand
		if wire.Strict(body, &a) != nil || !a.Valid() {
			return d, wire.ErrConflict
		}
	}
	return d, nil
}
