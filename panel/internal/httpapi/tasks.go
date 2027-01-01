package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func (a *App) startManagement() {
	a.worker("billing", 15*time.Second, a.accounts)
	a.worker("limiter-references", time.Second, a.retryReferences)
	a.worker("limiter-sync", time.Second, a.retryLimits)
	a.worker("limiter", 10*time.Second, a.oldLimiters)
	a.worker("runtime", 3*time.Second, a.syncRuntime)
	a.startNotifications()
}
func (a *App) accounts(ctx context.Context) error {
	// Scan active subjects that are due, with a full pass once per calendar
	// hour. Registration and usage also settle synchronously in their own tx.
	now := time.Now()
	hour := now.Unix() / 3600
	if a.refreshReminders.Swap(false) {
		// An earlier account may have been scanned before the configuration
		// changed. Preserve the request for a full pass even if a scan fails.
		a.lastHour.Store(0)
	}
	full := a.lastHour.Load() != hour
	var after int64
	var failures error
	for {
		query := "SELECT id FROM user WHERE id>?"
		args := []any{after}
		if !full {
			query += " AND ((role_id<>0 AND status=1 AND exp_time<=?) OR EXISTS(SELECT 1 FROM user_tunnel g WHERE g.user_id=user.id AND g.status=1 AND g.exp_time<=?) OR id IN(SELECT user_id FROM telegram_reminder_state WHERE next_due_at<=?))"
			args = append(args, now.UnixMilli(), now.UnixMilli(), now.UnixMilli())
		}
		rows, err := store.Rows(ctx, a.DB, query+" ORDER BY id LIMIT 128", args...)
		if err != nil {
			return err
		}
		for _, u := range rows {
			after = u.I("id")
			err = billing.Transaction(ctx, a.DB, func(tx *sql.Tx) error {
				l, e := billing.Lock(ctx, tx, after)
				if e != nil {
					return e
				}
				if full {
					if e = stat(l); e != nil {
						return e
					}
				}
				gs, e := l.Grants()
				if e != nil {
					return e
				}
				for _, r := range append([]Row{l.Owner}, gs...) {
					if e = l.Settle(r, nil); e != nil {
						return e
					}
					if e = l.Expire(r); e != nil {
						return e
					}
				}
				return l.Reconcile()
			})
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				failures = err
			}
		}
		if len(rows) < 128 {
			break
		}
	}
	if full && failures == nil {
		if _, err := a.DB.ExecContext(ctx, "DELETE FROM statistics_flow WHERE created_time<?", now.Add(-48*time.Hour).UnixMilli()); err != nil {
			return err
		}
		a.lastHour.Store(hour)
	}
	return failures
}

// Preserve quiet hours and the legacy total snapshot. A retry, a manual
// reset or an hourly scan must never replace an already posted increment.
func stat(l *billing.Ledger) error {
	end := l.Now.Truncate(time.Hour)
	n, err := store.Scalar(l.Ctx, l.Tx, "SELECT COUNT(*) FROM statistics_flow WHERE user_id=? AND created_time>=? AND created_time<?", l.Owner.I("id"), end.UnixMilli(), end.Add(time.Hour).UnixMilli())
	if err != nil || n != 0 {
		return err
	}
	return l.AddHourly(end, 0)
}
