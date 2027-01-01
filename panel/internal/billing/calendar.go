package billing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

// Natural boundaries have their own due index and do not need a traffic
// event. A stale entry after deletion is retained as accounting history.
func Calendar(ctx context.Context, db *store.DB, at int64) error {
	var first error
	rs, e := store.Rows(ctx, db, `SELECT b.*,COALESCE(u.id,g.user_id) AS uid FROM billing_balance_state b FORCE INDEX(idx_balance_reset)
 LEFT JOIN user u ON b.subject_kind='user' AND u.id=b.subject_id
 LEFT JOIN user_tunnel g ON b.subject_kind='grant' AND g.id=b.subject_id
 WHERE b.next_reset_at<=? AND (u.id IS NOT NULL OR g.id IS NOT NULL) ORDER BY b.next_reset_at LIMIT 256`, at)
	if e != nil {
		return e
	}
	for _, r := range rs {
		e = Transaction(ctx, db, func(tx *sql.Tx) error {
			l, e := Lock(ctx, tx, r.I("uid"))
			if e != nil {
				return e
			}
			l.Now = time.UnixMilli(at)
			v := l.Owner
			if r.S("subject_kind") == Grant {
				v, e = l.Grant(r.I("subject_id"))
				if e != nil {
					return e
				}
			}
			if e = l.Settle(v, nil); e != nil {
				return e
			}
			return l.Expire(v)
		})
		if e != nil && !errors.Is(e, sql.ErrNoRows) && first == nil {
			first = e
		}
	}
	return first
}

type BoundaryPlan struct {
	Kind                       string
	ID, Period, Original, Next int64
}

func (p BoundaryPlan) col() string {
	if p.Kind == Grant {
		return "grant_id"
	}
	return "user_id"
}
func (p BoundaryPlan) Outstanding(ctx context.Context, q store.Queryer) ([]int64, error) {
	if p.Next == 0 {
		return nil, nil
	}
	rs, e := store.Rows(ctx, q, `SELECT DISTINCT node_id FROM resource_authority WHERE `+p.col()+`=? AND blocked_at IS NULL AND GREATEST(planned_until,applied_until)>? ORDER BY node_id`, p.ID, p.Next)
	var nodes []int64
	for _, r := range rs {
		nodes = append(nodes, r.I("node_id"))
	}
	return nodes, e
}
func (p BoundaryPlan) Notify(ctx context.Context, tx *sql.Tx, at int64, reason string) error {
	rs, e := store.Rows(ctx, tx, `SELECT DISTINCT owner_kind,owner_id FROM resource_authority WHERE `+p.col()+`=? AND purpose<>'retired' ORDER BY owner_kind,owner_id`, p.ID)
	if e != nil {
		return e
	}
	for _, x := range rs {
		if e = QueueOwner(ctx, tx, x.S("owner_kind"), x.I("owner_id"), reason, false, at); e != nil {
			return e
		}
	}
	return nil
}
func (p BoundaryPlan) Check(l *Ledger, v Row, day int64) error {
	if p.Next == 0 {
		return nil
	}
	state, e := l.stateFor(v)
	if e != nil {
		return e
	}
	if p.Kind != balanceKind(v) || p.ID != v.I("id") || p.Period != state.I("period_id") || p.Original != state.I("next_reset_at") || p.Next != state.I("planned_limit") || p.Next != store.NextBoundary(l.Now.UnixMilli(), day) {
		return store.ErrConflict
	}
	return nil
}
func (p BoundaryPlan) Cancel(ctx context.Context, db *store.DB, at int64) error {
	if p.Next == 0 {
		return nil
	}
	return db.Tx(ctx, func(tx *sql.Tx) error {
		res, e := tx.ExecContext(ctx, `UPDATE billing_balance_state SET planned_limit=NULL WHERE subject_kind=? AND subject_id=? AND planned_limit=?`, p.Kind, p.ID, p.Next)
		if e != nil {
			return e
		}
		n, e := res.RowsAffected()
		if e != nil || n == 0 {
			return e
		}
		return p.Notify(ctx, tx, at, "cancel-calendar")
	})
}
func (p BoundaryPlan) Message(nodes []string) string {
	when := "无自动重置"
	if p.Original != 0 {
		when = time.UnixMilli(p.Original).In(Zone).Format("2006-01-02 15:04")
	}
	return fmt.Sprintf("节点「%s」尚未确认缩短许可或停流，未修改账期。原计划为 %s（北京时间）", strings.Join(nodes, "、"), when)
}

// Reserve the prospective deadline, then release SQL locks before any RPC.
func BeginBoundary(ctx context.Context, db *store.DB, kind string, id, day, at int64, check func(Row) error) (BoundaryPlan, error) {
	plan := BoundaryPlan{Kind: kind, ID: id}
	if day == 0 {
		return plan, nil
	}
	e := db.Tx(ctx, func(tx *sql.Tx) error {
		uid := id
		if kind == Grant {
			var e error
			uid, e = store.Scalar(ctx, tx, "SELECT user_id FROM user_tunnel WHERE id=?", id)
			if e != nil {
				return e
			}
		}
		l, e := Lock(ctx, tx, uid)
		if e != nil {
			return e
		}
		l.Now = time.UnixMilli(at)
		v := l.Owner
		if kind == Grant {
			v, e = l.Grant(id)
			if e != nil {
				return e
			}
		} else if v.I("role_id") == 0 {
			return nil
		}
		if check != nil {
			if e = check(v); e != nil {
				return e
			}
		}
		if v.I("flow_reset_time") == day {
			return nil
		}
		if e = l.Settle(v, nil); e != nil {
			return e
		}
		s, e := l.stateFor(v)
		if e != nil {
			return e
		}
		old, next := s.I("next_reset_at"), store.NextBoundary(at, day)
		if next == 0 || old != 0 && next >= old {
			return nil
		}
		plan.Period, plan.Next, plan.Original = s.I("period_id"), next, old
		if e = store.RequireOne(ctx, tx, `UPDATE billing_balance_state SET planned_limit=? WHERE subject_kind=? AND subject_id=? AND planned_limit IS NULL`, next, kind, id); e != nil {
			return e
		}
		nodes, e := plan.Outstanding(ctx, tx)
		if e != nil || len(nodes) == 0 {
			return e
		}
		return plan.Notify(ctx, tx, at, "shorten-calendar")
	})
	if e != nil {
		return BoundaryPlan{}, e
	}
	return plan, e
}
func RecoverPlans(ctx context.Context, db *store.DB, at int64) error {
	rows, e := store.Rows(ctx, db, "SELECT * FROM billing_balance_state WHERE planned_limit IS NOT NULL")
	if e != nil {
		return e
	}
	for _, v := range rows {
		plan := BoundaryPlan{Kind: v.S("subject_kind"), ID: v.I("subject_id"), Next: v.I("planned_limit")}
		if e = plan.Cancel(ctx, db, at); e != nil {
			return e
		}
	}
	return nil
}
