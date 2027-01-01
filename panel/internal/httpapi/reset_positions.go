package httpapi

import (
	"context"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"sync"
	"time"
)

// Read positions only on explicit reset. The node takes a read-only
// marker in the live counter stream. It must not change a meter, segment
// or allowance if the operator's transaction subsequently fails.
func (c *Call) resetPositions(id int64, user bool) ([]billing.ObservedCut, error) {
	if !c.managed || id <= 0 {
		return nil, nil
	}
	col := "grant_id"
	if user {
		col = "user_id"
	}
	rows, e := store.Rows(c.Ctx, c.DB, "SELECT * FROM resource_authority WHERE owner_kind='forward' AND "+col+"=? AND purpose IN ('current','candidate','drain','held') ORDER BY node_id,scope_key", id)
	if e != nil {
		return nil, e
	}
	ctx, cancel := context.WithTimeout(c.Ctx, 6*time.Second)
	defer cancel()
	var mu sync.Mutex
	var cuts []billing.ObservedCut
	op := wire.ID()
	dispatch(ctx, rows, 6, func(ctx context.Context, row Row) {
		t, err := permission.Decode(row)
		if err != nil || len(t.Meters) == 0 {
			return
		}
		cmd := wire.ResourceCommand{Scope: t.Scope}
		cmd.Sign(op, "inspect", wire.ReadReset)
		start := millis()
		r, err := c.permissions.Operation(ctx, cmd)
		end := millis()
		if err != nil || r.Details == nil || r.Proof != wire.Fingerprint("inspect", []any{cmd.Step, *r.Details}) {
			return
		}
		for _, m := range t.Meters {
			for _, cut := range r.Details.Positions {
				if cut.Stream != m.Stream || cut.BindingID != m.BindingID || !cut.Overlaps(start, end) {
					continue
				}
				mu.Lock()
				cuts = append(cuts, billing.ObservedCut{Meter: m, Point: cut})
				mu.Unlock()
				break
			}
		}
	})
	return cuts, c.Ctx.Err()
}
