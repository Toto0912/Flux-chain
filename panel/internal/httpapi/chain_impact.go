package httpapi

import (
	"fmt"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func chainEditValues(r Row) Row {
	return copyFields(r, "name", "protocol", "chain_engine", "in_node_id", "in_port", "hops_json", "remote_addr", "target_host", "target_port", "strategy",
		"probe_mode", "udp_echo_port", "probe_interval_ms", "probe_timeout_ms", "switch_threshold_ms")
}
func chainDescription(d route.Definition, engine string) string {
	parts := []string{fmt.Sprintf("%s · %s · %s:%d", editEngine(engine), strings.ToUpper(d.Protocol), d.Name(d.Entry), d.Port)}
	for _, group := range d.Groups {
		names := make([]string, 0, len(group.NodeIDs))
		for _, id := range group.NodeIDs {
			names = append(names, d.Name(id))
		}
		parts = append(parts, strings.Join(names, " / "))
	}
	return strings.Join(parts, " → ")
}
func chainDisplayReview(old, next Row) editImpact {
	p := editImpact{Target: "转发链 · " + old.S("name")}
	p.bind("chain-display", []any{old.I("id"), chainEditValues(old)}, next.S("name"))
	return p
}
func (c *Call) chainReview(q store.Queryer, old Row, d route.Definition) (editImpact, error) {
	p := editImpact{Target: "转发链 · " + old.S("name")}
	before, e := definition(c.Ctx, q, old)
	if e != nil {
		return p, e
	}
	scopes, e := c.reviewedObjects(q, "chain", old.I("id"))
	if e != nil {
		return p, e
	}
	p.References = []string{"当前 " + chainDescription(before, old.S("effective_engine")), "调整后 " + chainDescription(d, d.Rule.S("chain_engine"))}
	current := "需重新核实入口、各跳监听和出口，TCP 连接及 UDP 会话可能中断。"
	if len(scopes) == 0 {
		current = "当前运行范围待核实，重建监听可能中断 TCP 连接和 UDP 会话。"
	}
	if old.I("status") == 0 {
		current = "保持暂停。更新各跳监听和计量归属，重新启用时核实新路径。"
	}
	p.Effects = []string{current}
	p.bind("chain", []any{old.I("id"), chainEditValues(old), old.I("status"), old.I("selected_path_index"), old.I("desired_rev"), old.I("policy_epoch"), scopes}, chainEditValues(d.Rule))
	return p, nil
}
func (c *Call) confirmChainReview(q store.Queryer, mode string, old Row, d route.Definition) error {
	if mode != "edit" {
		return nil
	}
	review, e := c.chainReview(q, old, d)
	if e != nil {
		return e
	}
	return c.recheck(review)
}
func (c *Call) previewChain(old, next Row) Result {
	d, e := definition(c.Ctx, c.DB, next)
	if e != nil {
		return Failure(e)
	}
	if e = c.checkMembers(c.Ctx, c.DB, d); e != nil {
		return Failure(e)
	}
	if next.S("chain_engine") == "nftables" {
		if e = c.chainCheck(d).err(); e != nil {
			return Failure(e)
		}
	}
	if _, e = prepareChain(c.Ctx, c.DB, &d, old); e != nil {
		return Failure(e)
	}
	p, e := c.chainReview(c.DB, old, d)
	if e != nil {
		return Failure(e)
	}
	return OK(Row{"impact": p})
}
