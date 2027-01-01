package billing

import (
	"database/sql"
	"errors"
	"fmt"
	"html"
	"math/big"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

const Day = 86400000

type band struct{ stage, gib int64 }

func bands(n int64) []band {
	b := []band{{1, n}}
	if n > 1 {
		b = append(b, band{2, n / 2})
	}
	return append(b, band{4, 0})
}
func (b band) bytes() *big.Int { return new(big.Int).Lsh(big.NewInt(b.gib), 30) }
func subject(r Row) string {
	if r.Has("tunnel_id") {
		return "GRANT"
	}
	return "ACCOUNT"
}
func (l *Ledger) Suspend(r Row, forget bool) error {
	where := "user_id=?"
	args := []any{l.Owner.I("id")}
	if subject(r) == "GRANT" {
		where += " AND subject_type='GRANT' AND subject_id=?"
		args = append(args, r.I("id"))
	}
	rows, err := store.Rows(l.Ctx, l.Tx, "SELECT id FROM telegram_reminder_state WHERE "+where+" ORDER BY id FOR UPDATE", args...)
	if err != nil {
		return err
	}
	for _, s := range rows {
		if forget {
			if err = l.exec("DELETE FROM telegram_reminder_event WHERE state_id=?", s.I("id")); err != nil {
				return err
			}
			if err = l.exec("DELETE FROM telegram_reminder_state WHERE id=?", s.I("id")); err != nil {
				return err
			}
		} else {
			if err = l.cancel(s); err != nil {
				return err
			}
			if err = l.exec("UPDATE telegram_reminder_state SET epoch=-1,next_due_at=NULL,natural_expiry=NULL WHERE id=?", s.I("id")); err != nil {
				return err
			}
		}
	}
	return nil
}
func (l *Ledger) cancel(s Row) error {
	return l.exec("UPDATE telegram_reminder_event SET status='CANCELLED',lease_token=NULL,lease_until=NULL WHERE state_id=? AND status IN ('PENDING','SENDING','FAILED')", s.I("id"))
}
func (l *Ledger) state(r Row, metric string) (Row, error) {
	return store.One(l.Ctx, l.Tx, "SELECT * FROM telegram_reminder_state WHERE user_id=? AND subject_type=? AND subject_id=? AND metric=? FOR UPDATE", l.Owner.I("id"), subject(r), r.I("id"), metric)
}
func (l *Ledger) prepare(r Row, metric string, threshold, expiry, epoch int64, reset bool) (Row, bool, error) {
	s, err := l.state(r, metric)
	chat := l.Owner.S("telegram_chat_id")
	if errors.Is(err, sql.ErrNoRows) {
		if epoch < 0 || metric == "TIME" && expiry <= 0 {
			return nil, false, nil
		}
		s = Row{"user_id": l.Owner.I("id"), "subject_type": subject(r), "subject_id": r.I("id"), "metric": metric, "threshold_value": threshold, "expiry": expiry, "chat_id": chat, "cycle_no": 1, "epoch": epoch, "skipped": 0}
		id, e := store.Insert(l.Ctx, l.Tx, "telegram_reminder_state", s)
		s["id"] = id
		return s, true, e
	}
	if err != nil {
		return nil, false, err
	}
	cycle := reset || s.I("expiry") != expiry || s.I("threshold_value") != 0 && s.S("chat_id") != chat
	if !cycle && s.I("epoch") == epoch && s.I("threshold_value") == threshold {
		return s, false, nil
	}
	if err = l.cancel(s); err != nil {
		return nil, false, err
	}
	delta := Row{"threshold_value": threshold, "expiry": expiry, "chat_id": chat, "epoch": epoch, "next_due_at": nil}
	if cycle {
		delta["cycle_no"] = s.I("cycle_no") + 1
		delta["skipped"] = 0
		delta["natural_expiry"] = nil
		if err = l.exec("DELETE FROM telegram_reminder_event WHERE state_id=? AND cycle_no<? AND status IN ('SENT','CANCELLED','FAILED') AND triggered_at<? LIMIT 512", s.I("id"), s.I("cycle_no"), l.Now.UnixMilli()-30*Day); err != nil {
			return nil, false, err
		}
	}
	for k, v := range delta {
		s[k] = v
	}
	return s, true, store.Update(l.Ctx, l.Tx, "telegram_reminder_state", delta, "id=?", s.I("id"))
}
func (l *Ledger) emit(s Row, stage int64, msg string) error {
	now := l.Now.UnixMilli()
	return l.exec(`INSERT INTO telegram_reminder_event(state_id,user_id,cycle_no,stage,epoch,chat_id,body,triggered_at,next_attempt_at)
 VALUES(?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE
 body=IF(status='CANCELLED',VALUES(body),body),epoch=IF(status='CANCELLED',VALUES(epoch),epoch),
 chat_id=IF(status='CANCELLED',VALUES(chat_id),chat_id),triggered_at=IF(status='CANCELLED',VALUES(triggered_at),triggered_at),
 next_attempt_at=IF(status='CANCELLED',VALUES(next_attempt_at),next_attempt_at),
 attempts=IF(status='CANCELLED',0,attempts),error_code=IF(status='CANCELLED',NULL,error_code),
 status=IF(status='CANCELLED','PENDING',status)`, s.I("id"), l.Owner.I("id"), s.I("cycle_no"), stage, s.I("epoch"), s.S("chat_id"), msg, now, now)
}
func (l *Ledger) subscribed() bool {
	u := l.Owner
	return u.I("role_id") != 0 && u.Bool("telegram_notify_enabled") && u.S("telegram_chat_id") != ""
}
func (l *Ledger) Eligible(r Row, at int64) (bool, error) {
	if !l.subscribed() {
		return false, nil
	}
	if r.Has("tunnel_id") {
		ok, e := l.Eligible(l.Owner, at)
		if e != nil || !ok {
			return false, e
		}
	}
	expiry := r.I("exp_time")
	if expiry > 0 && expiry < at {
		return false, nil
	}
	if r.I("status") == 1 {
		return true, nil
	}
	if expiry <= 0 {
		return false, nil
	}
	s, e := l.state(r, "TIME")
	if errors.Is(e, sql.ErrNoRows) {
		return false, nil
	}
	return s.I("natural_expiry") == expiry, e
}
func format(ms int64) string { return time.UnixMilli(ms).In(Zone).Format("2006-01-02 15:04:05") }
func (l *Ledger) Plan(r, before Row, reset bool) error {
	if l.Owner.I("role_id") == 0 {
		return nil
	}
	now := l.Now.UnixMilli()
	threshold := l.Owner.I("telegram_notify_remain_flow_gb")
	changed := before != nil && (before.I("in_flow") != r.I("in_flow") || before.I("out_flow") != r.I("out_flow") || before.I("flow") != r.I("flow"))
	renew := false
	if changed {
		old, newBalance, window := Balance(before), Balance(r), band{1, threshold}.bytes()
		renew = newBalance.Cmp(old) > 0 && (reset || old.Sign() == 0 || old.Cmp(window) <= 0 && newBalance.Cmp(window) > 0)
	}
	if !l.subscribed() && !renew {
		return nil
	}
	epoch := int64(-1)
	if l.subscribed() {
		n, e := store.Scalar(l.Ctx, l.Tx, "SELECT notify_epoch FROM telegram_config WHERE id=1 AND enabled=1 AND notify_auth_failed=0 AND NULLIF(bot_token_enc,'') IS NOT NULL LOCK IN SHARE MODE")
		if e == nil {
			epoch = n
		} else if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
	}
	allow, err := l.Eligible(r, now)
	if err != nil {
		return err
	}
	if renew && (!allow || epoch < 0) {
		_, _, err = l.prepare(r, "FLOW", threshold, 0, -1, true)
		if err != nil {
			return err
		}
	}
	if epoch < 0 {
		return nil
	}
	kind, name := "账号", l.Owner.S("user")
	if r.Has("tunnel_id") {
		kind = "隧道授权"
		if err = l.Tx.QueryRowContext(l.Ctx, "SELECT name FROM tunnel WHERE id=?", r.I("tunnel_id")).Scan(&name); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	name = html.EscapeString(name)
	if allow {
		s, init, err := l.prepare(r, "FLOW", threshold, 0, epoch, renew)
		if err != nil {
			return err
		}
		balance := Balance(r)
		fire := func(b band, v *big.Int) error {
			if s.I("skipped")&b.stage != 0 {
				return nil
			}
			step := fmt.Sprintf("%d GiB", b.gib)
			if b.gib == 0 {
				step = "已耗尽"
			}
			return l.emit(s, b.stage, fmt.Sprintf("<b>%s流量提醒</b>\n%s\n触发档位：%s\n本次余额：%s 字节\n%s", kind, name, step, v.String(), format(now)))
		}
		if init {
			initial := balance
			if changed && !renew {
				initial = Balance(before)
			}
			var current band
			var skipped int64
			for _, b := range bands(threshold) {
				if initial.Cmp(b.bytes()) <= 0 {
					skipped |= current.stage
					current = b
				}
			}
			if skipped != 0 {
				if err = l.exec("UPDATE telegram_reminder_state SET skipped=skipped | ? WHERE id=?", skipped, s.I("id")); err != nil {
					return err
				}
			}
			if current.stage != 0 {
				if err = fire(current, initial); err != nil {
					return err
				}
			}
		}
		if changed {
			for _, b := range bands(threshold) {
				if Balance(before).Cmp(b.bytes()) > 0 && balance.Cmp(b.bytes()) <= 0 {
					if err = fire(b, balance); err != nil {
						return err
					}
				}
			}
		}
	}
	if before != nil && r.I("exp_time") == before.I("exp_time") && r.I("status") == before.I("status") {
		return nil
	}
	expiry := r.I("exp_time")
	days := l.Owner.I("telegram_notify_expire_days")
	valid, e := l.Eligible(r, min(now, expiry))
	if e != nil {
		return e
	}
	if !valid {
		// A grant can outlive its parent. Stop scheduling it until the
		// parent is renewed and the grant is reconciled.
		return l.exec("UPDATE telegram_reminder_state SET next_due_at=NULL WHERE user_id=? AND subject_type=? AND subject_id=? AND metric='TIME' AND next_due_at IS NOT NULL", l.Owner.I("id"), subject(r), r.I("id"))
	}
	s, _, err := l.prepare(r, "TIME", days, expiry, epoch, false)
	if err != nil || s == nil {
		return err
	}
	var due any
	if expiry > 0 {
		left := max(int64(0), expiry-now)
		remain := left / Day
		if left%Day != 0 {
			remain++
		}
		if remain <= days {
			if err = l.exec("UPDATE telegram_reminder_event SET status='CANCELLED',lease_token=NULL,lease_until=NULL WHERE state_id=? AND cycle_no=? AND stage>? AND status IN ('PENDING','SENDING')", s.I("id"), s.I("cycle_no"), remain); err != nil {
				return err
			}
			detail := "已到期"
			if remain > 0 {
				detail = fmt.Sprintf("已进入到期前 %d 天提醒区间\n剩余：%d 天 %d 小时 %d 分 %d 秒", remain, left/Day, left/3600000%24, left/60000%60, left/1000%60)
			}
			if err = l.emit(s, remain, fmt.Sprintf("<b>%s到期提醒</b>\n%s\n%s\n到期：%s\n触发：%s", kind, name, detail, format(expiry), format(now))); err != nil {
				return err
			}
		}
		if remain > 0 {
			due = expiry - min(days, remain-1)*Day
		}
	}
	if s.S("next_due_at") == store.String(due) {
		return nil
	}
	return l.exec("UPDATE telegram_reminder_state SET next_due_at=? WHERE id=?", due, s.I("id"))
}
func (l *Ledger) Reconcile() error {
	if !l.subscribed() {
		return nil
	}
	if err := l.Plan(l.Owner, nil, false); err != nil {
		return err
	}
	grants, e := l.Grants()
	if e != nil {
		return e
	}
	for _, g := range grants {
		if err := l.Plan(g, nil, false); err != nil {
			return err
		}
	}
	return nil
}
