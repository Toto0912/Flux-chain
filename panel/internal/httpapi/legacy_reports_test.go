//go:build dbtest

// Legacy input is executable only in the isolated compatibility suite.
package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The former v2-development payloads remain available to isolated historical
// tests only. The production router has no endpoint that accepts them.
func (a *App) acceptMeter(ctx context.Context, info session.Info, req wire.UsageReport) session.Result {
	instance := info.Hello.Startup.InstanceID
	if c, ok := a.live(info.NodeID); ok && c.SessionID == info.ID {
		instance = c.InstanceID
	}
	if err := billing.Meter(ctx, a.DB, info.NodeID, instance, req.UsageBatch); err != nil {
		if errors.Is(err, billing.ErrRollback) {
			return session.Result{Status: 409, Body: []byte("rolled-back"), RolledBack: true}
		}
		return response(409, "unconfirmed usage")
	}
	if !a.current(info.NodeID, info.ID) {
		return response(409, "session changed")
	}
	body, _ := json.Marshal(wire.ACK(req.UsageBatch))
	return session.Result{Status: 200, Body: body}
}
func (a *App) upload(ctx context.Context, i session.Info, b json.RawMessage) session.Result {
	var r wire.TrafficReportItem
	var raw map[string]json.RawMessage
	if wire.Decode(b, &r) != nil || json.Unmarshal(b, &raw) != nil || len(raw["d"]) == 0 || len(raw["u"]) == 0 || string(raw["d"]) == "null" || string(raw["u"]) == "null" || r.D < 0 || r.U < 0 {
		return response(400, "invalid report")
	}
	if r.N == "web_api" || strings.HasPrefix(r.N, "fcx_") {
		return response(200, "ok")
	}
	s, ok := billing.Parse(r.N)
	if !ok {
		return response(400, "invalid service")
	}
	err := billing.Transaction(ctx, a.DB, func(tx *sql.Tx) error {
		if err := billing.Gost(ctx, tx, i.NodeID, s, r); err != nil {
			return err
		}
		if !a.current(i.NodeID, i.ID) {
			return billing.ErrOwnership
		}
		return nil
	})
	switch {
	case err == nil:
		return response(200, "ok")
	case errors.Is(err, billing.ErrRollback):
		return session.Result{Status: 409, Body: []byte("rolled-back"), RolledBack: true}
	case errors.Is(err, billing.ErrInvalid):
		return response(400, "invalid number")
	case errors.Is(err, billing.ErrOwnership) || errors.Is(err, sql.ErrNoRows):
		return response(403, "forbidden")
	default:
		return response(500, "accounting unconfirmed")
	}
}
