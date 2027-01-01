package httpapi

import (
	"context"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

// An old forced deletion deliberately leaves only forward_operation. v1
// used "deploy" even for this tombstone. Never interpret a live deploy
// or an arbitrary local service as an instruction to delete.
func legacyForwardStop(r Row) bool {
	id := r.I("forward_id")
	if id <= 0 || r.S("token") == "" || r.S("switch_config") != "" {
		return false
	}
	for _, p := range []string{"old_", "new_"} {
		name := r.S(p + "name")
		if r.I(p+"entry") <= 0 || !strings.HasPrefix(name, strconv.FormatInt(id, 10)+"_") || !gost.IsManagedForward(name+"_tcp") {
			return false
		}
	}
	op := r.S("operation_type")
	if r.I("present") == 0 {
		return r.S("rule_name") != "" && (op == "remove" || op == "deploy" && r.S("engine_op_id") == "")
	}
	return op == "pause" && r.I("status") == -2 || op == "remove" && r.I("status") == -3
}

func (a *App) checkLegacyTasks(ctx context.Context, rep *assessment) error {
	blockers := map[string]bool{}
	if rep.Tasks["switch"] > 0 {
		blockers["SWITCH_UNCONFIRMED"] = true
	}
	if rep.Tasks["operations"] > 0 {
		blockers["PRIOR_OPERATION_UNCONFIRMED"] = true
	}
	actions, err := store.Rows(ctx, a.DB, `SELECT op.*, f.id AS present,f.status,EXISTS (SELECT 1 FROM engine_resource r WHERE r.owner_kind='forward' AND r.owner_id=op.forward_id AND r.state<>'retired') AS kernel_owned FROM forward_operation op LEFT JOIN forward f ON f.id=op.forward_id`)
	if err != nil {
		return err
	}
	stops := map[string]bool{}
	for _, r := range actions {
		id := r.I("forward_id")
		k := groupKey("forward", id)
		g, ok := rep.groups[k]
		if !ok {
			g = cutover.Group{Kind: "forward", ID: id, Step: "review"}
		}
		if !legacyForwardStop(r) {
			g.Issue = "LEGACY_FORWARD_CHANGE"
		} else {
			stops[k] = true
			g.Enabled = false
			if r.I("present") == 0 {
				g.Name = r.S("rule_name")
				g.Engine = "gost"
				if r.I("kernel_owned") == 1 {
					g.Engine = "nftables"
				}
			}
			for _, item := range resources(r) {
				if item.Bit&r.I("remaining") != 0 {
					g.Nodes = append(g.Nodes, item.Node)
				}
			}
		}
		rep.groups[k] = g
	}
	cleanup, err := store.Rows(ctx, a.DB, "SELECT chain_id,kind,resources FROM chain_cleanup")
	if err != nil {
		return err
	}
	for _, r := range cleanup {
		id := r.I("chain_id")
		k := groupKey("chain", id)
		g, ok := rep.groups[k]
		if !ok {
			blockers["ORPHAN_CHAIN_CLEANUP"] = true
			continue
		}
		switch r.S("kind") {
		case "pause", "delete", "nft-pause", "nft-delete":
			stops[k] = true
			g.Enabled = false
			var refs []route.Resource
			if wire.Decode([]byte(r.S("resources")), &refs) != nil {
				g.Issue = "INVALID_CLEANUP"
				break
			}
			for _, v := range refs {
				if !validResource(id, v) {
					g.Issue = "INVALID_CLEANUP"
					break
				}
				g.Nodes = append(g.Nodes, v.Node)
			}
		default:
			g.Issue = "LEGACY_CHAIN_CHANGE"
		}
		rep.groups[k] = g
	}
	rules, e := store.Rows(ctx, a.DB, `SELECT 'forward' AS kind,id,status,effective_engine,forward_engine AS desired,confirmed_rev,desired_rev FROM forward
 UNION ALL SELECT 'chain',id,status,effective_engine,chain_engine,confirmed_rev,desired_rev FROM forward_chain`)
	if e != nil {
		return e
	}
	found := map[string]bool{}
	for _, r := range rules {
		key := groupKey(r.S("kind"), r.I("id"))
		found[key] = true
		if stops[key] {
			continue
		}
		g := rep.groups[key]
		// QuotaPauseService persists status=-2 before writing any operation.
		pause := r.S("kind") == "forward" && r.I("status") == -2
		if (!pause && (r.I("status") < 0 || r.I("status") > 1)) || g.Engine != r.S("desired") || g.Engine != "gost" && g.Engine != "nftables" || r.I("confirmed_rev") != r.I("desired_rev") {
			g.Issue = "PRIOR_RULE_UNCONFIRMED"
			rep.groups[key] = g
		}
	}
	var unknown int64
	unknown, e = store.Scalar(ctx, a.DB, `SELECT COUNT(*) FROM engine_usage_binding b WHERE `+store.PendingBinding+` AND NOT EXISTS
 (SELECT 1 FROM engine_resource r WHERE r.binding_id=b.binding_id AND r.state<>'retired')`)
	if e != nil {
		return e
	}
	if unknown > 0 {
		blockers["MISSING_SETTLEMENT_RESOURCES"] = true
	}
	nodes := map[int64]bool{}
	for _, n := range rep.Nodes {
		nodes[n.ID] = true
	}
	for key, g := range rep.groups {
		slices.Sort(g.Nodes)
		g.Nodes = slices.Compact(g.Nodes)
		rep.groups[key] = g
		if !found[key] && !stops[key] {
			g.Issue = "OWNER_MISSING"
		}
		for _, node := range g.Nodes {
			if !nodes[node] {
				g.Issue = "UNKNOWN_DEPENDENCY"
			}
		}
		if g.Issue != "" {
			blockers[g.Issue] = true
			rep.groups[key] = g
		}
	}
	for k := range blockers {
		rep.Blockers = append(rep.Blockers, k)
	}
	sort.Strings(rep.Blockers)
	return nil
}
