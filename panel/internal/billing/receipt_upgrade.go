package billing

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Called only on the first transition from an older writer. Ordinary
// restarts, resume and sweep never recompute the legacy upper bound.
func (r *ReceiptRotation) PrepareLegacy(ctx context.Context, db *store.DB) error {
	status := r.Status()
	if !status.NeedsPreparation {
		return nil
	}
	if status.Error != "" {
		return errors.New(status.Error)
	}
	var after string
	for {
		keys, e := store.Rows(ctx, db, "SELECT stream_key FROM meter_stream WHERE stream_key>? ORDER BY stream_key LIMIT 64", after)
		if e != nil {
			return e
		}
		for _, v := range keys {
			after = v.S("stream_key")
			e = db.Tx(ctx, func(tx *sql.Tx) error {
				s, e := store.One(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", after)
				if e != nil {
					return e
				}
				return verifyLegacy(ctx, tx, s, r.before[after])
			})
			if e != nil {
				return e
			}
		}
		if len(keys) < 64 {
			break
		}
	}
	r.before = nil
	r.mu.Lock()
	r.status.NeedsPreparation = false
	r.mu.Unlock()
	return r.SetPaused(true)
}

// Verify applied prices in order, ignoring pending and inapplicable changes.
// The origin revision identifies whether a saved interval used one tariff.
func legacyTariffs(ctx context.Context, tx *sql.Tx, s Row, m wire.Meter) (int64, error) {
	rows, e := store.Rows(ctx, tx, "SELECT * FROM meter_price WHERE stream_key=? AND state IN ('active','closed') ORDER BY pricing_rev", s.S("stream_key"))
	if e != nil {
		return 0, e
	}
	if len(rows) == 0 {
		return 0, ErrOwnership
	}
	base := m.Origin
	for i, row := range rows {
		p, e := priceFrom(row)
		if e != nil || !p.Valid() || p.Base != base || row.I("applied_at") <= 0 ||
			i == 0 && row.S("command_id") != "origin" || i > 0 && p.PricingRev != rows[i-1].I("pricing_rev")+1 {
			return 0, ErrOwnership
		}
		if i == len(rows)-1 {
			if row.S("state") != "active" || p.PricingRev != s.I("pricing_rev") {
				return 0, ErrOwnership
			}
		} else {
			base, e = position(row, "end")
			if e != nil || !base.Covers(p.Base) || row.S("state") != "closed" {
				return 0, ErrOwnership
			}
		}
	}
	return rows[0].I("pricing_rev"), nil
}

// A failed migration cannot infer its original high-water mark from the
// cursor at repair time. Save the exact old-writer interval in the guard.
type legacyInterval struct {
	After    int64 `json:"after"`
	Through  int64 `json:"through"`
	PriceRev int64 `json:"priceRev"`
}

func (g *receiptGuard) preserve(span legacyInterval) {
	if span.After >= span.Through || g.protects(span.Through) {
		return
	}
	if span.After == 0 && g.LegacyUntil == 0 && len(g.Reverted) == 0 {
		g.LegacyUntil = span.Through
		return
	}
	end := g.LegacyUntil
	if n := len(g.Reverted); n > 0 {
		end = g.Reverted[n-1][1]
	}
	g.Reverted = append(g.Reverted, [2]int64{max(end, span.After), span.Through})
}

func verifyLegacy(ctx context.Context, tx *sql.Tx, s Row, before int64) error {
	now := time.Now().UnixMilli()
	key, last := s.S("stream_key"), s.I("last_seq")
	g, e := readGuard(ctx, tx, key, last)
	if e != nil {
		return e
	}
	if g.invalid {
		receiptWarning(key, 0, last, g.Blocked)
		return nil
	}
	// Never unfreeze by restarting. A planned rollback while a stream
	// is blocked may add another distinct interval to verify later.
	if g.Blocked != "" && (before == last || before == 0 && (g.BlockedSeq == nil || *g.BlockedSeq != 0)) {
		return nil
	}
	v, reason, e := inspectProtection(ctx, tx, s)
	if e != nil {
		return e
	}
	span := legacyInterval{After: before, Through: last}
	if v.originRev > 0 {
		span.PriceRev = s.I("pricing_rev")
	}
	if g.Blocked != "" {
		for _, prev := range g.Unverified {
			if prev.After == span.After && prev.Through == span.Through {
				return nil
			}
		}
		g.Unverified = append(g.Unverified, span)
		return saveGuard(ctx, tx, g, now)
	}
	if before < 0 || before > last {
		reason = "rollback cursor inconsistent"
	}
	if reason != "" {
		receiptWarning(key, 0, last, reason)
		g.block(reason, last)
		g.Unverified = []legacyInterval{span}
		g.RecoverySegment, g.ReferencedSeq = v.brokenSegment, v.missingSeq
		return saveGuard(ctx, tx, g, now)
	}
	if e = v.pin(ctx, tx, key, now); e != nil {
		return e
	}
	if span.PriceRev == v.originRev || last <= before || g.protects(last) {
		return nil
	}
	g.preserve(span)
	return saveGuard(ctx, tx, g, now)
}

// BeforeRollback is an explicit, rare operator action before running a
// pre-rotation v2 writer. Normal pause/resume must not move retention limits.
func (r *ReceiptRotation) BeforeRollback(ctx context.Context, db *store.DB) error {
	r.control.Lock()
	defer r.control.Unlock()
	if r.Status().State != "paused" {
		return errors.New("请先暂停回执清理并等候在途事务结束")
	}
	rows, e := store.Rows(ctx, db, "SELECT stream_key,last_seq FROM meter_stream WHERE last_seq>0")
	if e != nil {
		return e
	}
	saved := rotationCheckpoint{Installation: r.installation, Mode: "legacy", Before: map[string]int64{}}
	for _, v := range rows {
		saved.Before[v.S("stream_key")] = v.I("last_seq")
	}
	if e = store.Checkpoint(r.path, saved); e != nil {
		return e
	}
	r.mu.Lock()
	r.status.NeedsPreparation = true
	r.mu.Unlock()
	return nil
}
