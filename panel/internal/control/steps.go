package control

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// CloseID identifies a child of a single deployment. After a chain repoint,
// one relay can still serve members from several path decisions. Sharing
// an operation ID across those different intents correctly fails at the node.
// Keep the original ID for the initial path and for ordinary forwards.
func CloseID(s wire.Scope, deployment string) string {
	base := "close-" + deployment
	if s.Owner.OwnerKind != "chain" || s.PathRev == s.Object.Generation {
		return base
	}
	return wire.IntentID(base, s)
}

// Recovery keeps the original deployment root. Different path decisions
// on the same node must not share the replay key of one recovery intent.
func recoveryID(prefix string, s wire.Scope, deployment string) string {
	if s.Owner.OwnerKind == "chain" && s.PathRev != s.Object.Generation {
		return prefix + wire.IntentID(prefix+deployment, s)
	}
	return prefix + deployment
}

func RestoreID(s wire.Scope, deployment string) string {
	return recoveryID("restore-", s, deployment)
}

func ReopenID(s wire.Scope, deployment string) string {
	return recoveryID("reopen-", s, deployment)
}

// The prefix is only a cheap filter for ordinary GOST renewals, never a
// source of the original deployment ID.
func IsRestore(op string) bool { return strings.HasPrefix(op, "restore-") }

// A plan declared by an older panel can have a path-specific slot under
// the common ID. Only reuse that exact declaration, never allocate a root
// or reinterpret a command that has already been signed.
func RegisteredRecovery(ctx context.Context, q store.Queryer, s wire.Scope, deployment string, kernel bool) (string, error) {
	prefix := "reopen-"
	if kernel {
		prefix = "restore-"
	}
	id, old := recoveryID(prefix, s, deployment), prefix+deployment
	if id == old {
		return id, nil
	}
	r, err := ResumeIntent(ctx, q, s, id, wire.Autonomous)
	if errors.Is(err, sql.ErrNoRows) {
		id = old
		r, err = ResumeIntent(ctx, q, s, id, wire.Autonomous)
	}
	if err != nil {
		return "", err
	}
	root, err := Lookup(ctx, q, deployment)
	if err != nil {
		return "", err
	}
	if r != root {
		return "", wire.ErrConflict
	}
	return id, nil
}

func StopID(s wire.Scope, rev int64) string {
	return wire.Fingerprint("restriction-member", []any{s.Key(), rev})
}
func RetireID(s wire.Scope, rev int64) string {
	return wire.Fingerprint("restriction-release", []any{s.Key(), rev})
}

// A host confirmed destroyed may come back before the independent
// missing-meter review. Online retirement must then collect its own
// final proof, never use the missing-host payload or manufacture a root.
func ReturnedID(op string) string { return wire.Fingerprint("retire-returned-host", op) }
func StopMembers(s wire.Scope, rev int64) []Member {
	end := RetireID(s, rev)
	v := []Member{Allow(s, StopID(s, rev), "restrict"), Allow(s, end, "retire")}
	if s.Object.Engine == "gost" && s.Owner.OwnerKind == "forward" && s.Object.Role == "entry" {
		v = append(v, Allow(s, ReturnedID(end), "retire"))
	}
	return v
}

// Each participant is registered with the actual local deny revision. The
// numbers can differ between nodes in the same administrative decision.
func Stops(ctx context.Context, tx *sql.Tx, o wire.Owner) ([]Member, error) {
	rows, e := store.Rows(ctx, tx, `SELECT a.scope_key,a.goal,n.deny_rev FROM resource_authority a JOIN node_authority_sync n
 ON n.node_id=a.node_id AND n.scope_kind=a.owner_kind AND n.scope_id=a.owner_id WHERE a.owner_kind=? AND a.owner_id=? AND a.purpose<>'retired' ORDER BY a.scope_key`, o.OwnerKind, o.OwnerID)
	if e != nil {
		return nil, e
	}
	var out []Member
	for _, row := range rows {
		var g struct{ Scope wire.Scope }
		rev := row.I("deny_rev")
		if rev <= 0 || json.Unmarshal([]byte(row.S("goal")), &g) != nil || !g.Scope.Valid() || g.Scope.Owner != o || key(g.Scope) != row.S("scope_key") {
			return nil, wire.ErrConflict
		}
		out = append(out, StopMembers(g.Scope, rev)...)
	}
	return out, nil
}
func RegisterStop(ctx context.Context, tx *sql.Tx, o wire.Owner, reason string, at int64) error {
	members, e := Stops(ctx, tx, o)
	if e != nil || len(members) == 0 {
		return e
	}
	_, e = BeginIntent(ctx, tx, Plan{ID: wire.ID(), Purpose: "restrict", Owner: o, Digest: wire.Fingerprint("stop-plan", []any{o, reason, at}), Members: members}, at)
	return e
}

func PriceID(s wire.Scope, command string) string {
	return wire.Fingerprint("price-member", []any{s.Key(), command})
}
func Prices(ctx context.Context, tx *sql.Tx, tid int64, command string, ratio string, flow, at int64) error {
	rows, e := store.Rows(ctx, tx, `SELECT DISTINCT a.scope_key,a.goal FROM resource_authority a JOIN meter_stream m
 ON m.owner_kind=a.owner_kind AND m.owner_id=a.owner_id AND m.node_id=a.node_id AND m.instance_id=a.instance_id
 JOIN meter_price p ON p.stream_key=m.stream_key WHERE m.tunnel_id=? AND p.command_id=? AND a.purpose<>'retired'`, tid, command)
	if e != nil {
		return e
	}
	var group []Member
	for _, row := range rows {
		var g struct {
			Scope  wire.Scope
			Meters []wire.Meter
		}
		if json.Unmarshal([]byte(row.S("goal")), &g) != nil || !g.Scope.Valid() || key(g.Scope) != row.S("scope_key") {
			return wire.ErrConflict
		}
		for _, m := range g.Meters {
			if m.TunnelID == tid {
				group = append(group, Allow(g.Scope, PriceID(g.Scope, command), "price"))
				break
			}
		}
	}
	if len(group) == 0 {
		return nil
	}
	_, e = BeginIntent(ctx, tx, Plan{ID: command, Purpose: "price", Digest: wire.Fingerprint("price", []any{tid, command, ratio, flow}), Members: group}, at)
	return e
}
