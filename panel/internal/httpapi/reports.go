package httpapi

import (
	"context"

	"encoding/json"
	"errors"

	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (a *App) settleUsage(ctx context.Context, i session.Info, req wire.Settlement) (wire.SettlementResult, error) {
	site := wire.Site{InstallationID: a.Control.Snapshot().Installation, NodeID: i.NodeID, InstanceID: i.Instance}
	if site.InstanceID == "" {
		site.InstanceID = i.Hello.Startup.InstanceID
	}
	if c, ok := a.live(i.NodeID); ok && c.SessionID == i.ID {
		if site.InstanceID != "" && site.InstanceID != c.InstanceID {
			return wire.SettlementResult{}, billing.ErrOwnership
		}
		site.InstanceID = c.InstanceID
	}
	if a.Receipts == nil {
		return wire.SettlementResult{}, errors.New("回执控制器尚未就绪")
	}
	return a.Receipts.Settle(ctx, a.DB, site, req, time.Now().UnixMilli())
}
func response(status int, body string) session.Result {
	return session.Result{Status: status, Body: []byte(body)}
}
func (a *App) reports(parent context.Context, info session.Info, ev wire.Report) session.Result {
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	if !a.current(info.NodeID, info.ID) || ev.Session != info.ID {
		return response(401, "unauthorized")
	}
	switch ev.Type {
	case wire.Config:
		var inv wire.Inventory
		if wire.Decode(ev.Data, &inv) != nil {
			return response(400, "invalid configuration")
		}
		if err := a.inventory(ctx, info, inv); err != nil {
			return response(409, "inventory unconfirmed")
		}
		return response(200, "ok")
	case wire.Settle:
		var req wire.Settlement
		if !wire.Has(info.Hello.Features, wire.SettlementFeature) || wire.Strict(ev.Data, &req) != nil || req.Validate() != nil || req.Meter.Stream.Site.NodeID != info.NodeID {
			return response(400, "invalid settlement")
		}
		if a.settle == nil {
			return response(503, "settlement unavailable")
		}
		result, err := a.settle(ctx, info, req)
		if err != nil {
			if errors.Is(err, billing.ErrRollback) {
				return session.Result{Status: 409, Body: []byte("rolled-back"), RolledBack: true}
			}
			return response(409, "settlement unconfirmed")
		}
		if !a.current(info.NodeID, info.ID) {
			return response(409, "session changed")
		}
		status := 200
		if result.ACK == nil {
			status = 409
		} else if !result.ACK.Matches(req) || result.Reason != "" {
			return response(409, "invalid settlement confirmation")
		}
		body, _ := json.Marshal(result)
		return session.Result{Status: status, Body: body}
	}
	return response(400, "invalid report")
}
