package httpapi

import (
	"fmt"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func tunnelSettings(r Row) Row {
	return copyFields(r, "name", "traffic_ratio", "flow", "tcp_listen_addr", "udp_listen_addr", "protocol", "interface_name")
}

// Use the same stream predicate as PlanPrice. A retired binding does not
// change price just because the current rule still refers to this tunnel.
func (c *Call) tunnelReview(q store.Queryer, old, next Row, listener bool) (editImpact, error) {
	id := old.I("id")
	p := editImpact{Target: "隧道 · " + old.S("name")}
	price := billing.PriceChanged(old, next)
	var refs, streams []Row
	var e error
	if listener || price {
		refs, e = store.Rows(c.Ctx, q, `SELECT f.id,f.name,f.user_name,f.in_port,f.out_port,f.effective_engine,f.desired_rev,f.policy_epoch,f.status,n.name AS node_name
 FROM forward f JOIN tunnel t ON f.tunnel_id=t.id LEFT JOIN node n ON n.id=t.in_node_id WHERE f.tunnel_id=? ORDER BY f.id`, id)
		if e != nil {
			return p, e
		}
		owners := map[int64]bool{}
		for _, r := range refs {
			owners[r.I("id")] = true
			label := fmt.Sprintf("%s · %s · %s · %s:%d", r.S("user_name"), r.S("name"), editEngine(r.S("effective_engine")), r.S("node_name"), r.I("in_port"))
			if r.I("status") == 0 {
				label += " · 已暂停"
			}
			p.References = append(p.References, label)
		}
		if price {
			streams, e = store.Rows(c.Ctx, q, `SELECT m.stream_key,m.node_id,m.owner_id,m.pricing_rev,n.name AS node_name
 FROM meter_stream m LEFT JOIN node n ON n.id=m.node_id
 WHERE m.tunnel_id=? AND m.owner_kind='forward' AND m.state='active' ORDER BY m.stream_key`, id)
			if e != nil {
				return p, e
			}
			for _, m := range streams {
				oid := m.I("owner_id")
				if !owners[oid] {
					p.References = append(p.References, m.S("node_name")+" · 交接中的原转发")
					owners[oid] = true
				}
			}
			if len(p.References) > 0 {
				p.Effects = append(p.Effects, "计价调整 · "+changeText(rateText(old), rateText(next)),
					fmt.Sprintf("涉及 %d 条规则、%d 条当前计量流。以各入口实际生效位置切分费率，已排空的旧代沿用原价，已暂停的规则在重新启用时采用新价。", len(p.References), len(streams)))
				if !listener {
					p.Effects = append(p.Effects, "仅调整计价，无需重建监听。")
				}
			}
		}
		if listener && len(refs) > 0 {
			p.Effects = append(p.Effects, "同步监听配置可能中断所列规则的 TCP 连接和 UDP 会话。")
		}
	}
	p.bind("tunnel", []any{id, tunnelSettings(old), old.I("updated_time"), refs, streams}, tunnelSettings(next))
	return p, nil
}

// Per rule and node, show actual receipts, not the desired tunnel price.
// The two protocol streams can acknowledge at different times.
func (c *Call) priceProgress(tunnels []Row) error {
	rows, e := c.Rows(`SELECT m.tunnel_id,m.owner_id,m.node_id,n.name AS node_name,f.name AS rule_name,f.user_name,
 COUNT(*) AS total, SUM(CASE WHEN price.state='pending' THEN 1 ELSE 0 END) AS pending,
 MAX(CASE WHEN price.state='active' THEN price.applied_at END) AS applied_at
 FROM meter_stream m JOIN meter_price price ON price.stream_key=m.stream_key
 AND price.pricing_rev=(SELECT MAX(latest.pricing_rev) FROM meter_price latest WHERE latest.stream_key=m.stream_key AND latest.state IN ('active','pending'))
 LEFT JOIN node n ON n.id=m.node_id LEFT JOIN forward f ON f.id=m.owner_id
 WHERE m.owner_kind='forward' AND m.state='active'
 GROUP BY m.tunnel_id,m.node_id,m.owner_id,n.name,f.name,f.user_name
 HAVING MAX(price.pricing_rev)>1 ORDER BY m.tunnel_id,m.node_id,m.owner_id`)
	if e != nil {
		return e
	}
	byID := map[int64][]Row{}
	for _, r := range rows {
		tid := r.I("tunnel_id")
		byID[tid] = append(byID[tid], Row{"node": r.S("node_name"), "user": r.S("user_name"), "rule": r.S("rule_name"), "total": r.I("total"), "pending": r.I("pending"), "appliedAt": r.I("applied_at")})
	}
	for _, t := range tunnels {
		if list := byID[t.I("id")]; len(list) > 0 {
			t["price_progress"] = list
		}
	}
	return nil
}
