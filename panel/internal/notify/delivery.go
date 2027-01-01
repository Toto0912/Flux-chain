package notify

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

var ErrBinding = errors.New("Chat ID 已占用或当前账号无法绑定")

func (b *Bot) Bind(ctx context.Context, uid int64, chat string, c Row) error {
	if chat != "" && !User.MatchString(chat) {
		return ErrBinding
	}
	e := b.DB.Tx(ctx, func(tx *sql.Tx) error {
		l, e := billing.Lock(ctx, tx, uid)
		if e != nil {
			return e
		}
		if l.Owner.I("role_id") == 0 {
			return ErrBinding
		}
		var target, at any
		if chat != "" {
			cfg, e := store.One(ctx, tx, "SELECT * FROM telegram_config WHERE id=1 LOCK IN SHARE MODE")
			if e != nil {
				return e
			}
			if !cfg.Bool("enabled") || signature(cfg) != signature(c) || cfg.S("admin_chat_id") == chat || cfg.S("alert_chat_id") == chat || l.Owner.I("status") != 1 {
				return ErrBinding
			}
			if l.Owner.S("telegram_chat_id") == chat {
				return nil
			}
			target = chat
			at = Now()
		}
		if e = l.Suspend(l.Owner, true); e != nil {
			return e
		}
		return store.Update(ctx, tx, "user", Row{"telegram_chat_id": target, "telegram_bound_time": at, "telegram_notify_enabled": 0, "telegram_next_send_at": 0}, "id=?", uid)
	})
	if e == nil {
		b.Invalidate(uid)
		slog.Info("telegram binding updated", "user", uid, "bound", chat != "")
	}
	if store.Duplicate(e) {
		return ErrBinding
	}
	return e
}

// Claim has the same lock order as usage: owner, grant, reminder state, event.
// Completion must match the exact lease. A previous process can have sent an
// event even when it did not commit the ACK. Record this ambiguity on reclaim.
func (b *Bot) Claim(ctx context.Context, c Row, id, uid int64) (Row, error) {
	var event Row
	err := b.DB.Tx(ctx, func(tx *sql.Tx) error {
		l, e := billing.Lock(ctx, tx, uid)
		if e != nil {
			return e
		}
		now := Now()
		if l.Owner.I("telegram_next_send_at") > now {
			return nil
		}
		ref, e := store.One(ctx, tx, `SELECT s.subject_id,s.subject_type,s.id FROM telegram_reminder_event v JOIN telegram_reminder_state s ON s.id=v.state_id WHERE v.id=? AND v.user_id=? AND v.status='PENDING' AND v.next_attempt_at<=?`, id, uid, now)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		subject := l.Owner
		if ref.S("subject_type") == "GRANT" {
			subject, e = l.Grant(ref.I("subject_id"))
			if e != nil && !errors.Is(e, sql.ErrNoRows) {
				return e
			}
		}
		s, e := store.One(ctx, tx, "SELECT * FROM telegram_reminder_state WHERE id=? FOR UPDATE", ref.I("id"))
		if e != nil {
			return e
		}
		v, e := store.One(ctx, tx, "SELECT * FROM telegram_reminder_event WHERE id=? AND status='PENDING' FOR UPDATE", id)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		cfg, e := store.One(ctx, tx, "SELECT * FROM telegram_config WHERE id=1 LOCK IN SHARE MODE")
		if e != nil {
			return e
		}
		if !cfg.Bool("enabled") || cfg.Bool("notify_auth_failed") || signature(cfg) != signature(c) {
			return nil
		}
		at := v.I("triggered_at")
		if s.S("metric") == "TIME" {
			at = min(at, s.I("expiry"))
		}
		eligible, e := l.Eligible(subject, at)
		if e != nil {
			return e
		}
		if subject == nil || !eligible || s.I("user_id") != uid || c.I("notify_epoch") != s.I("epoch") || v.I("epoch") != s.I("epoch") || v.I("cycle_no") != s.I("cycle_no") || v.S("chat_id") != l.Owner.S("telegram_chat_id") || v.S("chat_id") != s.S("chat_id") || s.S("metric") == "TIME" && (s.I("expiry") != subject.I("exp_time") || v.I("stage") != daysRemaining(s.I("expiry"), now)) {
			return store.Update(ctx, tx, "telegram_reminder_event", Row{"status": "CANCELLED"}, "id=? AND status='PENDING'", id)
		}
		if s.S("metric") == "FLOW" {
			prior, e := store.Rows(ctx, tx, "SELECT id FROM telegram_reminder_event WHERE state_id=? AND cycle_no=? AND stage<? AND status IN ('PENDING','SENDING') LIMIT 1 FOR UPDATE", s.I("id"), v.I("cycle_no"), v.I("stage"))
			if e != nil || len(prior) > 0 {
				return e
			}
		}
		if e = store.Update(ctx, tx, "user", Row{"telegram_next_send_at": now + 1000}, "id=? AND telegram_next_send_at<=?", uid, now); e != nil {
			return e
		}
		lease := wire.ID()
		if e = store.RequireOne(ctx, tx, `UPDATE telegram_reminder_event SET status='SENDING',attempts=attempts+1,lease_token=?,lease_until=? WHERE id=? AND epoch=? AND cycle_no=? AND status='PENDING' AND next_attempt_at<=?`, lease, now+60000, id, v.I("epoch"), v.I("cycle_no"), now); e != nil {
			return e
		}
		event = v
		event["lease_token"] = lease
		event["account_name"] = l.Owner.S("user")
		return nil
	})
	if err != nil {
		return nil, err
	}
	return event, nil
}
func (b *Bot) Complete(ctx context.Context, c, v Row, reply Reply) error {
	status := "PENDING"
	var code, message any
	delay := int64(min(300, 1<<min(9, max(0, v.I("attempts"))))) * 1000
	if reply.OK {
		// The remote result is already known. Only the local lease update
		// gets a short grace period if shutdown cancelled the worker.
		var cancel context.CancelFunc
		ctx, cancel = deliveryCommit(ctx)
		defer cancel()
		status = "SENT"
		var res Row
		_ = wire.Decode(reply.Result, &res)
		message = res["message_id"]
	} else {
		code = reply.Code
		switch reply.Code {
		case 403, 400:
			status = "FAILED"
		case 429:
			delay = int64(max(1, reply.Parameters.Retry)) * 1000
		case -1:
			slog.Warn("telegram delivery uncertain", "event", v.I("id"))
		}
	}
	next := Now() + delay
	return b.DB.Tx(ctx, func(tx *sql.Tx) error {
		if reply.Code == 429 {
			if _, e := billing.Lock(ctx, tx, v.I("user_id")); e != nil {
				return e
			}
		}
		if reply.Code == 401 {
			if _, e := store.One(ctx, tx, "SELECT id FROM telegram_config WHERE id=1 FOR UPDATE"); e != nil {
				return e
			}
		}
		n, e := tx.ExecContext(ctx, `UPDATE telegram_reminder_event SET status=?,message_id=?,error_code=?,next_attempt_at=?,lease_token=NULL,lease_until=NULL WHERE id=? AND status='SENDING' AND lease_token=? AND cycle_no=? AND epoch=?`, status, message, code, next, v.I("id"), v.S("lease_token"), v.I("cycle_no"), v.I("epoch"))
		if e != nil {
			return e
		}
		if count, _ := n.RowsAffected(); count != 1 {
			return nil
		}
		if reply.Code == 401 {
			_, e = tx.ExecContext(ctx, "UPDATE telegram_config SET notify_auth_failed=1 WHERE id=1 AND notify_epoch=? AND BINARY bot_token_enc=?", v.I("epoch"), c.S("bot_token_enc"))
		}
		if reply.Code == 429 {
			_, e = tx.ExecContext(ctx, "UPDATE user SET telegram_next_send_at=GREATEST(telegram_next_send_at,?) WHERE id=?", next, v.I("user_id"))
		}
		return e
	})
}
func daysRemaining(expiry, now int64) int64 {
	if expiry <= now {
		return 0
	}
	return (expiry-now-1)/billing.Day + 1
}

// Consult indexed due dates independently of the slower quota sweep.
// Re-read ownership and the current subscription inside the account lock.
func (b *Bot) advanceDue(ctx context.Context, epoch, now int64) error {
	rows, err := store.Rows(ctx, b.DB, `SELECT user_id FROM telegram_reminder_state
		WHERE metric='TIME' AND next_due_at<=? AND epoch=?
		GROUP BY user_id ORDER BY MIN(next_due_at),user_id LIMIT 32`, now, epoch)
	if err != nil {
		return err
	}
	var failure error
	for _, r := range rows {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err = b.DB.Tx(ctx, func(tx *sql.Tx) error {
			l, e := billing.Lock(ctx, tx, r.I("user_id"))
			if e != nil {
				return e
			}
			return l.Reconcile()
		})
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			failure = err
		}
	}
	return failure
}

func (b *Bot) Deliver(ctx context.Context) error {
	c, e := b.Config(ctx)
	if e != nil || !c.Bool("enabled") {
		return e
	}
	now := Now()
	// A broken local configuration must not consume a delivery attempt or
	// be recorded as a Telegram 401.
	if token, err := b.Keys.OpenBot(c.S("bot_token_enc")); err != nil || !Token.MatchString(token) {
		return nil
	}
	if c.Bool("notify_auth_failed") {
		if !b.Allow("auth/"+signature(c), 1, time.Minute) || !b.Call(ctx, c, "getMe", Row{}).OK {
			return nil
		}
		res, err := b.DB.ExecContext(ctx, "UPDATE telegram_config SET notify_auth_failed=0 WHERE id=1 AND notify_auth_failed=1 AND notify_epoch=? AND BINARY bot_token_enc=?", c.I("notify_epoch"), c.S("bot_token_enc"))
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			return err
		}
		c["notify_auth_failed"] = 0
		if b.OnAuthRecovery != nil {
			b.OnAuthRecovery()
		}
	}
	dueErr := b.advanceDue(ctx, c.I("notify_epoch"), now)
	now = Now()
	resumed, e := b.DB.ExecContext(ctx, "UPDATE telegram_reminder_event SET status='PENDING',error_code=-1,lease_token=NULL,lease_until=NULL WHERE status='SENDING' AND lease_until<=?", now)
	if e != nil {
		return e
	}
	if n, _ := resumed.RowsAffected(); n > 0 {
		slog.Warn("telegram expired delivery leases, remote result unknown", "count", n)
	}
	// Exclude blocked successors before pagination. Claim rechecks the same
	// ordering under the per-user transaction after selecting a candidate.
	rows, e := store.Rows(ctx, b.DB, `SELECT MIN(e.id) AS id,e.user_id FROM telegram_reminder_event e
 JOIN user u ON u.id=e.user_id JOIN telegram_reminder_state s ON s.id=e.state_id
 WHERE e.status='PENDING' AND e.next_attempt_at<=? AND u.telegram_next_send_at<=?
 AND (s.metric<>'FLOW' OR NOT EXISTS (
    SELECT 1 FROM telegram_reminder_event prior WHERE prior.state_id=e.state_id
    AND prior.cycle_no=e.cycle_no AND prior.stage<e.stage AND prior.status IN ('PENDING','SENDING')
 ))
 GROUP BY e.user_id ORDER BY MIN(e.next_attempt_at),MIN(e.id) LIMIT 32`, now, now)
	if e != nil {
		return e
	}
	for _, r := range rows {
		v, e := b.Claim(ctx, c, r.I("id"), r.I("user_id"))
		if e != nil {
			return e
		}
		if v == nil {
			continue
		}
		active, e := store.Scalar(ctx, b.DB, `SELECT COUNT(*) FROM telegram_reminder_event e JOIN user u ON u.id=e.user_id JOIN telegram_config c ON c.id=1 WHERE e.id=? AND e.status='SENDING' AND e.lease_token=? AND e.lease_until>? AND e.chat_id=u.telegram_chat_id AND u.telegram_notify_enabled=1 AND c.enabled=1 AND c.notify_epoch=e.epoch AND BINARY c.bot_token_enc=?`, v.I("id"), v.S("lease_token"), Now(), c.S("bot_token_enc"))
		if e != nil {
			return e
		}
		if active != 1 {
			continue
		}
		text := fmt.Sprintf("【%s】 · 账号 %s\n%s", b.site(ctx), escape(v.S("account_name")), v.S("body"))
		reply := b.Send(ctx, c, v.S("chat_id"), text)
		if e = b.Complete(ctx, c, v, reply); e != nil {
			return e
		}
		if reply.Code == 401 {
			break
		}
	}
	return dueErr
}

func deliveryCommit(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
}

func (b *Bot) outageStart(n Row) (int64, bool) {
	offline, online := n.I("last_offline_time"), n.I("last_online_time")
	if offline > 0 && offline >= online {
		return offline, false
	}
	return max(b.started.UnixMilli(), online), true
}

func (b *Bot) recordNodeDelivery(parent context.Context, key string, begin int64, online bool) error {
	ctx, cancel := deliveryCommit(parent)
	defer cancel()
	if online {
		_, err := b.DB.ExecContext(ctx, "DELETE FROM telegram_user_alert_log WHERE alert_key=? AND last_sent_time=?", key, begin)
		return err
	}
	_, err := b.DB.ExecContext(ctx, "INSERT INTO telegram_user_alert_log(alert_key,last_sent_time) VALUES(?,?) ON DUPLICATE KEY UPDATE last_sent_time=VALUES(last_sent_time)", key, begin)
	return err
}

func (b *Bot) NodeAlerts(ctx context.Context) error {
	if time.Since(b.started) < 90*time.Second {
		return nil
	}
	c, e := b.Config(ctx)
	if e != nil || !c.Bool("enabled") || !c.Bool("node_alert_enabled") {
		return e
	}
	rows, e := store.Rows(ctx, b.DB, "SELECT id,name,last_online_time,last_offline_time FROM node ORDER BY id")
	if e != nil {
		return e
	}
	chat := Alert(c)
	if chat == "" {
		return nil
	}
	site, threshold := b.site(ctx), max(1, c.I("node_offline_minutes"))
	count, index := map[string]int{}, map[string]int{}
	for _, n := range rows {
		count[n.S("name")]++
	}
	for _, n := range rows {
		name := n.S("name")
		index[name]++
		if count[name] > 1 {
			name += fmt.Sprintf("（同名 %d/%d）", index[name], count[name])
		}
		id := n.I("id")
		key := fmt.Sprintf("node-v2/%d/%s", id, authShort(chat))
		down, e := store.Scalar(ctx, b.DB, "SELECT last_sent_time FROM telegram_user_alert_log WHERE alert_key=?", key)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		online := b.Online(id)
		if online {
			if down == 0 || Now()-n.I("last_online_time") < 10000 {
				continue
			}
			end := n.I("last_online_time")
			if end <= 0 {
				end = Now()
			}
			// down is the start used for this particular alert. A stale
			// last_offline_time can belong to a completely different outage.
			if b.Send(ctx, c, chat, nodeMessage(site, name, threshold, down, end, true, down != n.I("last_offline_time"))).OK {
				if e = b.recordNodeDelivery(ctx, key, down, true); e != nil {
					return e
				}
			}
		} else {
			since, estimated := b.outageStart(n)
			if down != 0 || Now()-since < 60000*threshold {
				continue
			}
			if b.Send(ctx, c, chat, nodeMessage(site, name, threshold, since, Now(), false, estimated)).OK {
				if e = b.recordNodeDelivery(ctx, key, since, false); e != nil {
					return e
				}
			}
		}
	}
	return nil
}
