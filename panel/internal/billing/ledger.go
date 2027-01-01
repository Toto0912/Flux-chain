// Package billing owns account/grant locks, calendar settlement and durable
// notification transitions. All mutations also used by usage ingestion take
// place in the caller's transaction, with the account locked first.
package billing

import (
	"context"
	"database/sql"
	"errors"
	"math/big"
	"time"
	_ "time/tzdata"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

type Row = store.Row

const GiB = 1 << 30

var Zone = store.Shanghai

func Period(now time.Time, day int64) int64 {
	if day < 1 || day > 31 {
		return 0
	}
	now = now.In(Zone)
	y, m, d := now.Date()
	last := time.Date(y, m+1, 0, 0, 0, 0, 0, Zone).Day()
	if d < min(int(day), last) {
		m--
		if m == 0 {
			m = 12
			y--
		}
	}
	return int64(y*100 + int(m))
}
func Baseline(now time.Time, day int64) any {
	if p := Period(now, day); p != 0 {
		return p
	}
	return nil
}
func Balance(r Row) *big.Int {
	v := big.NewInt(r.I("flow"))
	v.Lsh(v, 30)
	for _, k := range []string{"in_flow", "out_flow"} {
		v.Sub(v, big.NewInt(max(0, r.I(k))))
	}
	if v.Sign() < 0 {
		v.SetInt64(0)
	}
	return v
}
func Valid(r Row, now int64) bool {
	return r != nil && r.I("status") == 1 && r.I("exp_time") > now && Balance(r).Sign() > 0
}

type Ledger struct {
	Ctx   context.Context
	Tx    *sql.Tx
	Owner Row
	Now   time.Time
}

func Lock(ctx context.Context, tx *sql.Tx, uid int64) (*Ledger, error) {
	u, err := store.One(ctx, tx, "SELECT * FROM user WHERE id=? FOR UPDATE", uid)
	if err != nil {
		return nil, err
	}
	return &Ledger{ctx, tx, u, time.Now()}, nil
}
func (l *Ledger) Grant(id int64) (Row, error) {
	return store.One(l.Ctx, l.Tx, "SELECT * FROM user_tunnel WHERE user_id=? AND id=? FOR UPDATE", l.Owner.I("id"), id)
}
func (l *Ledger) Grants() ([]Row, error) {
	return store.Rows(l.Ctx, l.Tx, "SELECT * FROM user_tunnel WHERE user_id=? ORDER BY id FOR UPDATE", l.Owner.I("id"))
}
func (l *Ledger) exec(query string, args ...any) error {
	_, e := l.Tx.ExecContext(l.Ctx, query, args...)
	return e
}
func table(r Row) string {
	if r.Has("tunnel_id") {
		return "user_tunnel"
	}
	return "user"
}

// write persists and schedules reminders with the same locked before-image.
func (l *Ledger) write(r, delta Row, reset bool) error {
	before := r.Copy()
	if err := store.Update(l.Ctx, l.Tx, table(r), delta, "id=?", r.I("id")); err != nil {
		return err
	}
	for k, v := range delta {
		r[k] = v
	}
	if r.Has("role_id") {
		l.Owner = r
	}
	if l.Owner.I("role_id") == 0 {
		return nil
	}
	if before.I("status") != r.I("status") && r.I("status") != 1 {
		return l.Suspend(r, false)
	}
	if before.I("exp_time") != r.I("exp_time") && r.I("status") != 1 {
		return l.Suspend(r, false)
	}
	return l.Plan(r, before, reset)
}

func (l *Ledger) Expire(r Row) error {
	if l.Owner.I("role_id") == 0 || r.I("status") != 1 || r.I("exp_time") > l.Now.UnixMilli() {
		return nil
	}
	if err := l.Plan(r, nil, false); err != nil {
		return err
	}
	if l.subscribed() && r.I("exp_time") > 0 {
		// Preserve natural expiry while the bot itself is disabled. This marker
		// distinguishes automatic expiry from a manual suspension on re-enable.
		if old, e := l.state(r, "TIME"); errors.Is(e, sql.ErrNoRows) {
			if err := l.exec("INSERT INTO telegram_reminder_state(user_id,subject_type,subject_id,metric,threshold_value,expiry,chat_id,epoch) VALUES(?,?,?,'TIME',0,?,?,-1)", l.Owner.I("id"), subject(r), r.I("id"), r.I("exp_time"), l.Owner.S("telegram_chat_id")); err != nil {
				return err
			}
		} else if e != nil {
			return e
		} else if old.I("expiry") != r.I("exp_time") {
			if _, _, err := l.prepare(r, "TIME", l.Owner.I("telegram_notify_expire_days"), r.I("exp_time"), -1, false); err != nil {
				return err
			}
		}
	}
	if err := l.exec("UPDATE telegram_reminder_state SET natural_expiry=? WHERE user_id=? AND subject_type=? AND subject_id=? AND metric='TIME' AND expiry=?", r.I("exp_time"), l.Owner.I("id"), subject(r), r.I("id"), r.I("exp_time")); err != nil {
		return err
	}
	// A disabled balance is zero in every wallet, including those for other
	// tunnels. Version the change without clearing the natural-expiry marker.
	delta := Row{"status": 0}
	if err := l.changeBalance(r, delta); err != nil {
		return err
	}
	if err := store.Update(l.Ctx, l.Tx, table(r), delta, "id=?", r.I("id")); err != nil {
		return err
	}
	r["status"] = 0
	return l.Block(r)
}

// AddHourly records the exclusive end of the posting hour. Source 2 is
// the incremental format. Legacy rows keep NULL so even duplicate frozen
// samples survive migration without competing with the v2 unique key.
func (l *Ledger) AddHourly(end time.Time, amount uint64) error {
	total := l.Owner.I("in_flow") + l.Owner.I("out_flow")
	end = end.In(Zone).Truncate(time.Hour)
	_, err := l.Tx.ExecContext(l.Ctx, `INSERT INTO statistics_flow (user_id,created_time,time,flow,total_flow,source_version)
 VALUES (?,?,?,?,?,2) ON DUPLICATE KEY UPDATE flow=flow+VALUES(flow),total_flow=VALUES(total_flow)`,
		l.Owner.I("id"), end.UnixMilli(), end.Format("15:04"), amount, total)
	return err
}
