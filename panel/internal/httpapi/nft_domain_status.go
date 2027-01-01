package httpapi

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type domainExit struct {
	Node          int64
	Family        int
	Session, Name string
}
type domainView struct {
	Owner                nft.OwnerRef
	Revision, Epoch, UID int64
	Labels               []string
	Exits                []domainExit
}

func (c *Call) domainView(kind string, id int64) (domainView, error) {
	var view domainView
	table := "forward"
	if kind == "chain" && c.Admin() {
		table = "forward_chain"
	} else if kind != "forward" {
		return view, reject("无法核实所属规则")
	}
	f, e := c.owned(table, id)
	if e != nil || id < 1 {
		return view, reject("无法核实所属规则")
	}
	if !c.Admin() {
		s, err := loadSpec(c.Ctx, c.DB, f, nil, false)
		if err != nil || !allowed(s, millis()) || s.Grant.I("speed_id") != 0 {
			return view, reject("无法核实所属规则")
		}
	}
	view = domainView{Owner: nft.OwnerRef{Kind: kind, ID: id}, Revision: f.I("confirmed_rev"), Epoch: f.I("policy_epoch"), UID: f.I("user_id"), Labels: route.Targets(f)}
	if f.I("status") != 1 || f.S("effective_engine") != "nftables" || view.Revision <= 0 || len(view.Labels) == 0 {
		return view, reject("暂无生效的域名部署")
	}
	if f.I("desired_rev") != view.Revision {
		valid, err := exists(c.Ctx, c.DB, `SELECT 1 FROM engine_operation WHERE owner_kind='forward' AND owner_id=? AND rev=? AND expected_rev IN (?,0) AND phase='FAILED' AND failure_category='DEFINITE_NOT_APPLIED' AND operation_kind='update'`, id, f.I("desired_rev"), view.Revision)
		if kind != "forward" || err != nil || !valid {
			return view, reject("部署已变化，状态待核实")
		}
	}
	nodes, e := c.Rows(`SELECT DISTINCT e.node_id,n.name,e.family FROM engine_resource e JOIN node n ON e.node_id=n.id
 WHERE owner_kind=? AND owner_id=? AND generation=? AND policy_epoch=? AND role IN ('exit','forward') AND engine='nftables' AND e.state='active' ORDER BY e.node_id`, kind, id, view.Revision, view.Epoch)
	if e != nil {
		return view, e
	}
	if len(nodes) == 0 {
		return view, reject("域名状态待核实")
	}
	for _, r := range nodes {
		n := r.I("node_id")
		i, _ := c.info(n)
		view.Exits = append(view.Exits, domainExit{n, int(r.I("family")), i.ID, r.S("name")})
	}
	return view, nil
}
func (a *App) readDomain(ctx context.Context, v domainView, exit domainExit, admin bool) []Row {
	q := nft.DomainQuery{Schema: 2, Owner: v.Owner, NodeID: exit.Node, SessionID: exit.Session, Revision: v.Revision, PolicyEpoch: v.Epoch}
	var r nft.DomainStatus
	if q.SessionID == "" || a.rpc(ctx, q.NodeID, q.SessionID, "NftDomainStatus", q, &r) != nil || !a.current(q.NodeID, q.SessionID) || r.DomainQuery != q {
		return nil
	}
	return checkedTargets(r.Targets, v.Labels, exit.Family, admin)
}
func checkedTargets(rows []nft.DomainStatusRow, labels []string, family int, admin bool) []Row {
	if len(rows) != 2*len(labels) {
		return nil
	}
	out := make([]Row, len(rows))
	indices := map[string]int{}
	for i, x := range labels {
		indices[fmt.Sprintf("T%d/tcp", i+1)] = 2 * i
		indices[fmt.Sprintf("T%d/udp", i+1)] = 2*i + 1
		if x == "" {
			return nil
		}
	}
	for _, t := range rows {
		i, ok := indices[t.ID+"/"+t.Transport]
		if !ok || t.Family != family || out[i] != nil || route.Key(labels[i/2]) != route.Key(route.Addr(t.Host, t.Port)) {
			return nil
		}
		pending := t.Pending || !t.Guarded
		row := Row{"target": labels[i/2], "family": family, "transport": t.Transport, "pending": pending, "guarded": t.Guarded}
		if !pending {
			if t.Version > 0 {
				row["addressVersion"] = t.Version
			}
			for k, n := range map[string]int64{"attemptAt": t.Attempt, "successAt": t.Success, "changedAt": t.Changed} {
				if n > 0 {
					row[k] = n
				}
			}
			row["candidate"], row["cached"] = t.Candidate, t.Cached
			switch t.Reason {
			case "POLICY_REJECTED", "FAMILY_MISMATCH", "ECHO_REJECTED", "HEALTH_FAILED", "PUBLISH_FAILED", "BUDGET_EXHAUSTED", "TIMEOUT", "NOT_FOUND", "LOOKUP_FAILED", "NO_ADDRESS":
				row["reason"] = t.Reason
			}
			if admin {
				if engine.Family(t.IP) == family {
					row["ip"] = t.IP
				}
				row["member"] = t.Member
			}
		}
		out[i] = row
	}
	return out
}
func domainStatus(c *Call) Result {
	if !c.Admin() {
		key := fmt.Sprint("domain-status/", c.Actor.ID)
		if !c.operations.claim(key) {
			return Fail("域名状态正在查询，请稍后重试")
		}
		defer c.operations.release(key)
		if !c.admission.permit(key, 6, 5*time.Second) {
			return Fail("域名状态查询过于频繁，请稍后重试")
		}
	}
	kind, id := c.Body.S("kind"), c.Body.I("id")
	view, e := c.domainView(kind, id)
	if e != nil {
		return Failure(e)
	}
	ctx, cancel := context.WithTimeout(c.Ctx, 4*time.Second)
	defer cancel()
	values := make([]Row, len(view.Exits))
	c.routes.slots.parallel(ctx, len(values), func(i int) (int64, int64) { return view.Exits[i].Node, 0 }, func(i int) {
		targets := c.readDomain(ctx, view, view.Exits[i], c.Admin())
		if len(targets) > 0 {
			values[i] = Row{"pending": false, "targets": targets}
		}
	})
	for i, r := range values {
		if r == nil {
			r = Row{"pending": true, "targets": []Row{}}
			values[i] = r
		}
		if c.Admin() {
			r["nodeName"] = view.Exits[i].Name
		}
	}
	if latest, e := c.domainView(kind, id); e != nil || !reflect.DeepEqual(view, latest) {
		return Fail("部署已变化，状态待核实")
	}
	return OK(Row{"nodes": values})
}
