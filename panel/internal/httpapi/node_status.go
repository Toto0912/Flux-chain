package httpapi

func (a *App) nodeVerification(id, pending int64) Row {
	v := Row{"pending": pending}
	status := func(code, text string) Row { v["reason"] = code; v["text"] = text; return v }
	var last *inventoryCheck
	if item, ok := a.lastInventory.Load(id); ok {
		last = item.(*inventoryCheck)
		v["lastInventoryAt"] = last.At
	}
	i, online := a.info(id)
	if !online || !i.Active {
		if _, ok := a.startupIssues.Load(id); ok {
			return status("identity", "节点身份或启动资料待核实")
		}
		return status("offline", "控制离线，业务以最后确认的许可为限")
	}
	now := millis()
	if last == nil || last.SID != i.ID || now-last.At > 660000 {
		return status("reconciling", "节点已连接 · 正在核对计量和限制")
	}
	if raw, ok := a.readings.Load(id); ok {
		book := raw.(*usageBook)
		book.mu.RLock()
		defer book.mu.RUnlock()
		for _, r := range book.bySubject {
			if r.SID != i.ID || now-r.At > usageFreshMS {
				continue
			}
			if !r.Known {
				return status("meter", "部分用量待核实")
			}
			if r.Protected != "" {
				return status("protected", "部分业务等待计费确认")
			}
		}
	}
	if pending > 0 {
		return status("pending", "节点已连接 · 变更待核实")
	}
	return status("verified", "已收到本次连接的资源清单")
}
