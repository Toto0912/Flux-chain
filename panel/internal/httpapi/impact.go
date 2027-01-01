package httpapi

import (
	"errors"
	"fmt"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Only the business version and actual affected objects are bound here.
// A receipt timestamp or an ordinary allowance refresh is not a configuration change.
type editImpact struct {
	Stamp      string   `json:"stamp"`
	Version    string   `json:"version"`
	Target     string   `json:"target"`
	Effects    []string `json:"effects"`
	References []string `json:"references"`
}

var errImpact = errors.New("review changed")

func (p *editImpact) bind(kind string, old, next any) {
	p.Version = wire.Fingerprint(kind+"-version", old)
	p.Stamp = wire.Fingerprint(kind+"-review", []any{p.Version, next, p.Target, p.Effects, p.References})
}

func (c *Call) recheck(p editImpact) error {
	stamp, _ := c.Body["impactStamp"].(string)
	if stamp == "" || stamp != p.Stamp {
		return errImpact
	}
	return nil
}
func (c *Call) reviewedObjects(q store.Queryer, kind string, id int64) ([]Row, error) {
	return store.Rows(c.Ctx, q, `SELECT scope_key,purpose,node_id,mode_epoch FROM resource_authority
 WHERE owner_kind=? AND owner_id=? ORDER BY scope_key`, kind, id)
}
func editEngine(v string) string {
	if v == "nftables" {
		return v
	}
	return "GOST"
}
func rateText(r Row) string {
	direction := "单向"
	if r.I("flow") == 2 {
		direction = "双向"
	}
	return direction + " " + r.S("traffic_ratio") + "×"
}
func changeText(before, after string) string {
	if before == after {
		return before
	}
	return before + " → " + after
}

// The form predates the impact preview. Bind it to the stored rule before
// presenting health settings, without including traffic, sorting or renewals.
func forwardEditVersion(f Row) string {
	return wire.Fingerprint("forward-form", []any{
		f.I("id"), f.I("user_id"), f.I("status"), f.I("desired_rev"),
		f.S("effective_engine"), forwardFields(f),
	})
}

func (c *Call) checkForwardEdit(mode string, f Row) error {
	if mode != "edit" {
		return nil
	}
	b := c.Body
	if b.Has("expectedStatus") && (!validNumber(b, "expectedStatus", -1, 1) || b.I("expectedStatus") != f.I("status")) {
		return editConflict("规则状态")
	}
	return c.checkEdit("转发规则配置", forwardEditVersion(f))
}

func chainEditVersion(r Row) string {
	return wire.Fingerprint("chain-form", []any{
		r.I("id"), r.I("user_id"), r.I("status"), r.S("effective_engine"), chainEditValues(r),
	})
}

func tunnelEditVersion(t Row) string {
	return wire.Fingerprint("tunnel-form", []any{
		t.I("id"), t.I("type"), t.I("in_node_id"), t.I("out_node_id"), t.I("status"), tunnelSettings(t),
	})
}

// A stale form must stop here, without asking the client to preview the same
// draft again. A current form still needs a matching impact review to commit.
func (c *Call) checkEdit(label, current string) error {
	version, _ := c.Body["expectedVersion"].(string)
	if version == "" {
		return editConflict("编辑页面版本")
	}
	if version != current {
		return editConflict(label)
	}
	if stamp, _ := c.Body["impactStamp"].(string); !c.Body.Bool("preview") && stamp == "" {
		return errImpact
	}
	return nil
}

func (c *Call) editDescription(s forwardSpec, engine string) string {
	label := fmt.Sprintf("%s · %s:%d", editEngine(engine), s.Entry.S("name"), s.Rule.I("in_port"))
	if s.dual() && c.Admin() {
		label += fmt.Sprintf(" · %s:%d (%s)", s.Exit.S("name"), s.Rule.I("out_port"), strings.ToUpper(s.Tunnel.S("protocol")))
	}
	return label
}
func (c *Call) forwardReview(q store.Queryer, old, next forwardSpec, h *decision.Handoff) (editImpact, error) {
	f, n := old.Rule, next.Rule
	before, after := handoffVersion(old, f.S("effective_engine")), handoffVersion(next, n.S("forward_engine"))
	p := editImpact{Target: "普通转发 · " + f.S("name")}
	var scopes []Row
	var handoff string
	if !(sameRule(f, n) && before.Engine == after.Engine && f.I("status") >= 0) {
		var err error
		scopes, err = c.reviewedObjects(q, "forward", f.I("id"))
		if err != nil {
			return p, err
		}
		p.References = []string{changeText(c.editDescription(old, before.Engine), c.editDescription(next, after.Engine))}
		effect := "需要交接监听，现有 TCP 连接和 UDP 会话可能中断。"
		if f.I("status") == 0 {
			effect = "保存后规则仍暂停，需手动启用。"
		}
		if h != nil {
			handoff = h.Stamp
			p.Effects = append(p.Effects, "授权归属将从「"+old.Tunnel.S("name")+"」转到「"+next.Tunnel.S("name")+"」。",
				"按交接位置切分计价，旧连接的尾量保留原归属。"+changeText(rateText(old.Tunnel), rateText(next.Tunnel)))
			switch h.Choice {
			case "drain":
				effect = "监听交接时，新连接使用新隧道，原 TCP 连接和 UDP 会话限时排空。最迟在切换时原授权到期时停止（默认最长 6 小时），不再续期。撤权或额度耗尽会提前停止。"
			case "stop":
				effect = "需要先停流再交接监听，当前 TCP 连接和 UDP 会话将中断。核实新隧道后再恢复。"
			case "inactive":
				effect = "先核实停流，再交接监听和计量归属。保存后规则仍暂停，需手动启用。"
			}
		} else if f.I("status") != 0 && (len(scopes) == 0 || f.I("status") < 0) {
			effect = "原监听运行情况待核实，重新部署可能中断 TCP 连接和 UDP 会话。"
		}
		p.Effects = append(p.Effects, effect)
	}
	p.bind("forward", []any{f.I("id"), before, f.I("desired_rev"), f.I("policy_epoch"), f.I("status"), scopes}, []any{after, handoff})
	return p, nil
}
