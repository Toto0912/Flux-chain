package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// A pause preserves the physical meter. Compare the stopped reading with
// the original v2 stream. Nothing in this check advances its ACK or resets it.
func (a *App) stoppedAt(ctx context.Context, g cutover.Group) (map[string]wire.Position, error) {
	rows, err := store.Rows(ctx, a.DB, "SELECT * FROM resource_authority WHERE owner_kind=? AND owner_id=? AND purpose<>'retired'", g.Kind, g.ID)
	if err != nil {
		return nil, err
	}
	points := map[string]wire.Position{}
	for _, row := range rows {
		t, e := permission.Decode(row)
		if e != nil || row.I("blocked_at") == 0 {
			return nil, cutover.ErrScope
		}
		if len(t.Meters) == 0 {
			continue
		}
		op := wire.ResourceCommand{Scope: t.Scope}
		op.Sign(wire.ID(), "inspect", wire.ReadReset)
		start := millis()
		v, err := a.permissions.Operation(ctx, op)
		end := millis()
		if err != nil || v.Details == nil || v.Proof != wire.Fingerprint("inspect", []any{op.Step, *v.Details}) {
			return nil, cutover.ErrScope
		}
		for _, m := range t.Meters {
			for _, point := range v.Details.Positions {
				if point.Stream == m.Stream && point.BindingID == m.BindingID && point.Overlaps(start, end) {
					points[m.Stream.Key()] = point.Raw
					break
				}
			}
			if _, ok := points[m.Stream.Key()]; !ok {
				return nil, cutover.ErrScope
			}
		}
	}
	return points, nil
}

type checkpoint struct {
	policy           int64
	publication      string
	stop, tail       string
	enabled, present bool
	until            int64
}

// Lock only at the two decision boundaries. No RPCs or file exchanges are
// performed under these locks. Billing uses the same account-first order.
func lockTakeover(ctx context.Context, tx *sql.Tx) error {
	for _, q := range []string{
		"SELECT id FROM user ORDER BY id", "SELECT id FROM user_tunnel ORDER BY id",
		"SELECT id FROM tunnel ORDER BY id", "SELECT id FROM speed_limit ORDER BY id",
		"SELECT id FROM forward ORDER BY id", "SELECT id FROM forward_chain ORDER BY id",
		"SELECT owner_id FROM rule_intent", "SELECT id FROM node ORDER BY id",
		"SELECT scope_key FROM resource_authority", "SELECT stream_key FROM meter_stream",
		"SELECT binding_id FROM engine_usage_binding", "SELECT participant FROM takeover_commit",
	} {
		if _, e := store.Rows(ctx, tx, q+" FOR UPDATE"); e != nil {
			return e
		}
	}
	return nil
}

// Snapshot only stable deployment facts. Traffic, reset counters, periodic
// readbacks and control-session identity have their own live checks.
func takeoverConfig(ctx context.Context, q store.Queryer, g cutover.Group, r Row) (string, error) {
	// Only operator-controlled fields here. Publication will generate new
	// paths, resource identities, policy versions and confirmation revisions.
	v := forwardFields(r)
	if g.Kind == "chain" {
		v = chainEditValues(r)
		v["target_host"] = r.S("target_host")
		v["target_port"] = r.I("target_port")
		v["selected_path_index"] = r.I("selected_path_index")
	}
	v["user_id"] = r.I("user_id")
	v["engine"] = r.S("effective_engine")
	var info []any
	info = append(info, v)
	if g.Kind == "forward" && r != nil {
		for _, query := range []string{
			"SELECT * FROM tunnel WHERE id=?",
			"SELECT s.id,s.tunnel_id,s.speed FROM speed_limit s JOIN user_tunnel u ON u.speed_id=s.id WHERE u.tunnel_id=? AND u.user_id=? ORDER BY s.id",
		} {
			args := []any{r.I("tunnel_id")}
			if len(info) > 1 {
				args = append(args, r.I("user_id"))
			}
			rows, e := store.Rows(ctx, q, query, args...)
			if e != nil {
				return "", e
			}
			info = append(info, rows)
		}
	}
	for _, id := range g.Nodes {
		node, e := store.One(ctx, q, `SELECT id,ip,server_ip,http,tls,socks,port_sta,port_end,nft_local_ip,nft_exit_ip,nft_enabled,nft_admin_state,nft_policy_epoch FROM node WHERE id=?`, id)
		if e != nil {
			return "", e
		}
		info = append(info, node)
	}
	return cutover.Fingerprint(info), nil
}

func (a *App) transferCheckpoint(ctx context.Context, q store.Queryer, g cutover.Group, stopped map[string]wire.Position, now int64) (checkpoint, error) {
	var result checkpoint
	main, e := store.One(ctx, q, "SELECT * FROM "+transferTable(g)+" WHERE id=?", g.ID)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return result, e
	}
	cfg, e := takeoverConfig(ctx, q, g, main)
	if e != nil {
		return result, e
	}
	result.present = main != nil
	enabled := main.I("status") == 1
	if main != nil && (main.I("status") != 0 && !enabled || enabled && !g.Enabled || main.S("effective_engine") != g.Engine || main.S(g.Kind+"_engine") != g.Engine || main.I("confirmed_rev") != main.I("desired_rev")) {
		return result, cutover.ErrScope
	}
	if main == nil && g.Enabled {
		return result, cutover.ErrScope
	}
	intent, e := permission.ReadIntent(ctx, q, wire.Owner{OwnerKind: g.Kind, OwnerID: g.ID})
	if main != nil && (e != nil || (intent.S("intent") == permission.Enabled) != enabled || intent.S("scope_ref") != "" || intent.S("run_mode") != wire.Online || intent.I("policy_epoch") != main.I("policy_epoch")) {
		return result, reject("「%s」的启停意图、模式或限制版本与规则不一致", g.Name)
	}
	rows, e := store.Rows(ctx, q, "SELECT * FROM resource_authority WHERE owner_kind=? AND owner_id=? AND purpose<>'retired' ORDER BY scope_key", g.Kind, g.ID)
	if e != nil {
		return result, e
	}
	bindings, e := store.Rows(ctx, q, "SELECT * FROM meter_stream WHERE owner_kind=? AND owner_id=? AND state<>'ended'", g.Kind, g.ID)
	if e != nil {
		return result, e
	}
	meters := map[string]Row{}
	for _, m := range bindings {
		meters[m.S("stream_key")] = m
	}
	seen := map[wire.Scope]bool{}
	var targets []permission.Target
	var stops []string
	var tails []wire.Cursor
	measured := false
	for _, row := range rows {
		t, e := permission.Decode(row)
		if e != nil || t.Purpose != "current" || t.Mode != wire.Online || t.ModeEpoch != intent.I("mode_epoch") || !slices.Contains(g.Nodes, t.Scope.Object.Site.NodeID) || t.Scope.Owner.OwnerKind != g.Kind || t.Scope.Owner.OwnerID != g.ID {
			return result, cutover.ErrScope
		}
		if enabled {
			view := a.memberView(row, now)
			result.until = wire.Earliest(result.until, view.Until)
			if view.State != "running" || view.Reason != "ok" || view.Until <= now || permission.Check(ctx, q, t, now) != nil {
				return result, reject("「%s」有未核实的在线许可或计量", g.Name)
			}
		} else {
			var rec wire.Applied
			if row.I("blocked_at") == 0 || row.I("applied_until") != 0 || wire.Strict([]byte(row.S("receipt")), &rec) != nil || rec.Proof == "" || rec.Scope.Key() != t.Scope.Key() || rec.Scope.Object != t.Scope.Object || rec.Result != "BLOCKED" || rec.AppliedRev != row.I("applied_rev") || rec.Step.Action != "restrict" || rec.Step.TargetRev != rec.AppliedRev {
				return result, cutover.ErrScope
			}
			stops = append(stops, row.S("receipt"))
		}
		for _, m := range t.Meters {
			key := m.Stream.Key()
			mr := meters[key]
			cur, e := billing.CheckedCursor(mr, m)
			if e != nil || mr.S("state") != "active" || mr.S("gap") != "" || cur.Raw.D < m.Origin.D || cur.Raw.U < m.Origin.U {
				return result, cutover.ErrScope
			}
			if !enabled {
				if pos, ok := stopped[key]; !ok || pos != cur.Raw {
					return result, reject("「%s」停用尾量待确认", g.Name)
				}
				tails = append(tails, cur)
			}
			if cur.Seq > 0 && cur.Digest != "" && cur.Raw != m.Origin {
				measured = true
			}
			delete(meters, key)
		}
		targets = append(targets, t)
		seen[t.Scope] = true
	}
	for _, t := range targets {
		for _, dep := range t.Required {
			if !seen[dep] {
				return result, cutover.ErrScope
			}
		}
	}
	if len(meters) != 0 || (enabled && !measured) {
		return result, reject("请核实「%s」试流和 v2 计量回执", g.Name)
	}
	if !enabled && g.Enabled && (len(stops) == 0 || len(tails) == 0) && g.Publication != "" {
		return result, cutover.ErrScope
	}
	result.policy = main.I("policy_epoch")
	if g.Enabled && g.Configuration != cfg {
		return result, reject("「%s」与批准的业务配置不一致，请保持隔离并重新核实", g.Name)
	}
	// The second seal also covers generated routing data and meter origins.
	result.publication = publicationKey(cfg, targets, main)
	result.enabled = enabled
	if !enabled {
		result.stop = cutover.Fingerprint([]any{main.I("policy_epoch"), intent.S("intent"), stops})
		result.tail = cutover.Fingerprint(tails)
	}
	return result, nil
}

func (a *App) currentConfiguration(ctx context.Context, g cutover.Group) (string, error) {
	main, e := store.One(ctx, a.DB, "SELECT * FROM "+transferTable(g)+" WHERE id=?", g.ID)
	if e != nil {
		return "", e
	}
	return takeoverConfig(ctx, a.DB, g, main)
}
