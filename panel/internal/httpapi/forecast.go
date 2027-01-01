package httpapi

import (
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
)

func (a *App) forecast(v *ruleView, at int64, otherEntries bool) Row {
	end := int64(0)
	role := "当前许可"
	var entry *memberView
	healthy := !v.missing
	for i := range v.Steps {
		m := &v.Steps[i]
		if m.Purpose != "current" || m.Standby {
			continue
		}
		if m.State != "running" || m.Until == 0 {
			healthy = false
		}
		if entryRole(m.Role) {
			entry = m
		}
		if m.Until != 0 && (end == 0 || m.Until <= end) {
			end = m.Until
			switch m.Role {
			case "exit":
				role = "出口许可"
			case "relay":
				role = "中继许可"
			default:
				role = "入口许可"
			}
		}
	}
	if entry == nil {
		return nil
	}
	r := entry.sample
	// An unmetered administration entry has no usage reports. The only
	// applicable bound is its verified path deadline.
	unmetered := len(entry.item.Meters) == 0 && entry.item.GrantID == 0 && entry.Online && healthy && entry.ObservedAt > 0
	fresh := healthy && entry.Online && (unmetered || a.current(entry.NodeID, r.SID))
	if unmetered {
		r = reading{At: entry.ObservedAt, Received: entry.ObservedAt}
		r.Known = true
	}
	h := estimate(r, at, end, role, fresh)
	if unmetered && end > 0 {
		h.Seconds = h.MaxSeconds
		h.Limitation = ""
		h.Advice = "许可截止前需恢复面板连接，维护窗口应留有余量"
	} else if r.At == 0 && entry.Online && healthy {
		h.Limitation = "等待首份计量与余额数据"
	}
	if !healthy && entry.Online {
		h.Limitation = "必要节点的运行证据尚不完整"
		h.Seconds = nil
	}
	data := Row{"estimate": h, "at": r.At, "nodeId": entry.NodeID, "node": entry.Name, "otherEntries": otherEntries,
		"limited": r.Known && (r.UserLimited || r.GrantLimited), "protected": r.Protected != "", "known": r.Known, "historical": !fresh || !unmetered && at-r.At > usageFreshMS}
	if !r.Known {
		return data
	}
	data["pendingBytes"] = fmt.Sprint(r.Pending)
	data["oldest"] = r.Oldest
	if r.UserLimited || r.GrantLimited {
		data["unconfirmed"] = fmt.Sprint(r.Unconfirmed)
		data["offlineLeft"] = fmt.Sprint(r.OfflineLeft)
		if r.Intervals > 0 && r.Current.Restricted >= 0 {
			data["restrictedBps"] = r.Current.Restricted
		}
	}
	if r.UserLimited {
		data["userLeft"] = fmt.Sprint(r.UserLeft)
		if r.Intervals > 0 && r.Current.User >= 0 {
			data["userBps"] = r.Current.User
		}
	}
	if r.GrantLimited {
		data["grantLeft"] = fmt.Sprint(r.GrantLeft)
		if r.Intervals > 0 && r.Current.Grant >= 0 {
			data["grantBps"] = r.Current.Grant
		}
	}
	return data
}

// Read only. In particular this must not invoke listChains, probe
// scheduling, quota reset, deployment or an implicit maintenance change.
func maintenanceOverview(c *Call) Result {
	var out = []Row{}
	entries := map[int64]map[int64]bool{}
	for _, kind := range []string{"forward", "chain"} {
		stmt := `SELECT f.id,f.name,f.user_id,f.status,u.user AS account,t.name AS tunnel FROM forward f
            LEFT JOIN user u ON u.id=f.user_id LEFT JOIN tunnel t ON t.id=f.tunnel_id ORDER BY f.user_id,f.id`
		if kind == "chain" {
			stmt = `SELECT f.id,f.name,f.user_id,f.status,u.user AS account FROM forward_chain f
            LEFT JOIN user u ON u.id=f.user_id ORDER BY f.user_id,f.id`
		}
		rows, e := c.Rows(stmt)
		if e != nil {
			return Failure(e)
		}
		if e = c.projectRules(c.Ctx, kind, rows, true); e != nil {
			return Failure(e)
		}
		for _, r := range rows {
			v, ok := r["runtime"].(*ruleView)
			if !ok {
				continue
			}
			uid := r.I("user_id")
			origins := []Row{}
			if entries[uid] == nil {
				entries[uid] = map[int64]bool{}
			}
			for _, m := range v.Steps {
				if !entryRole(m.Role) {
					continue
				}
				origins = append(origins, Row{"nodeId": m.NodeID, "name": m.Name, "purpose": m.Purpose})
				if m.Purpose == "drain" || m.Purpose == "current" && v.DesiredState == permission.Enabled {
					entries[uid][m.NodeID] = true
				}
			}
			out = append(out, Row{"id": r.I("id"), "kind": kind, "userId": uid, "userName": r.S("account"), "name": r.S("name"), "tunnelName": r.S("tunnel"), "runtime": v, "entries": origins})
		}
	}
	at := millis()
	for _, r := range out {
		v := r["runtime"].(*ruleView)
		if v.DesiredState == permission.Enabled {
			r["forecast"] = c.forecast(v, at, len(entries[r.I("userId")]) > 1)
		}
	}
	return OK(Row{"at": at, "rules": out})
}
