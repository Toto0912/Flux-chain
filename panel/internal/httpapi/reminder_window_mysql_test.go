//go:build dbtest

package httpapi

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
)

const dayMS = int64(billing.Day)

func TestReminderAbsoluteCalendar(t *testing.T) {
	x := newBotFixture(t, "calendar_days")
	start := millis()
	x.exec("UPDATE user SET telegram_notify_enabled=1 WHERE id=?", x.uid)
	for _, n := range []int64{1, 3, 365} {
		expiry := start + n*dayMS
		x.exec("DELETE FROM telegram_reminder_state")
		x.exec("UPDATE user SET exp_time=?,telegram_notify_expire_days=? WHERE id=?", expiry, n, x.uid)
		err := x.ledger(func(l *billing.Ledger) error {
			for k := n + 1; k >= 0; k-- {
				at := expiry - k*dayMS
				if k > n {
					at = start - 1
				}
				l.Now = time.UnixMilli(at)
				if err := l.Reconcile(); err != nil {
					return err
				}
				if k > 0 {
					var next int64
					if err := l.Tx.QueryRow("SELECT next_due_at FROM telegram_reminder_state WHERE metric='TIME'").Scan(&next); err != nil || next != expiry-(k-1)*dayMS {
						return fmt.Errorf("days=%d stage=%d next=%d err=%v", n, k, next, err)
					}
				}
				if k > n {
					continue
				}
				l.Now = l.Now.Add(6 * time.Minute)
				res, err := l.Tx.Exec("UPDATE telegram_reminder_event SET status='SENT' WHERE stage=? AND triggered_at=? AND status='PENDING'", k, at)
				if err != nil {
					return err
				}
				if count, _ := res.RowsAffected(); count != 1 {
					return fmt.Errorf("late acknowledgement shifted stage %d", k)
				}
				if err = l.Reconcile(); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if x.int("SELECT COUNT(*) FROM telegram_reminder_event") != n+1 || x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE status='SENT'") != n+1 {
			t.Fatal("wrong event count", n)
		}
	}
	x.exec("DELETE FROM telegram_reminder_state")
	x.exec("UPDATE user SET exp_time=?,telegram_notify_expire_days=3 WHERE id=?", start+36*3600000, x.uid)
	plan := func(now int64) {
		t.Helper()
		if e := x.ledger(func(l *billing.Ledger) error { l.Now = time.UnixMilli(now); return l.Reconcile() }); e != nil {
			t.Fatal(e)
		}
	}
	plan(start)
	if r := x.one("SELECT stage,body FROM telegram_reminder_event"); r.I("stage") != 2 || !strings.Contains(r.S("body"), "1 天 12 小时") || x.int("SELECT next_due_at FROM telegram_reminder_state WHERE metric='TIME'") != start+12*3600000 {
		t.Fatal("fractional day", r)
	}
	plan(start + 4*dayMS)
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE status='PENDING' AND stage=0") != 1 || x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE status='CANCELLED' AND stage=2") != 1 {
		t.Fatal("replayed past days")
	}
	x.exec("DELETE FROM telegram_reminder_state")
	x.exec("UPDATE user SET exp_time=0 WHERE id=?", x.uid)
	plan(start)
	if x.int("SELECT COUNT(*) FROM telegram_reminder_state WHERE metric='TIME'") != 0 {
		t.Error("created undeliverable timer for account without expiry")
	}
}

func TestReminderCreditCycles(t *testing.T) {
	x := newBotFixture(t, "calendar_credit")
	const gb = int64(1 << 30)
	x.exec("UPDATE user SET flow=6,telegram_notify_enabled=1 WHERE id=?", x.uid)
	change := func(delta Row, reset bool) {
		t.Helper()
		if e := x.ledger(func(l *billing.Ledger) error {
			if delta != nil {
				if e := l.Apply(l.Owner, delta, reset); e != nil {
					return e
				}
			}
			return l.Reconcile()
		}); e != nil {
			t.Fatal(e)
		}
	}
	changes := func(want string) {
		t.Helper()
		r := x.one("SELECT GROUP_CONCAT(stage ORDER BY id) AS stages FROM telegram_reminder_event WHERE status IN ('SENT','PENDING')")
		if r.S("stages") != want {
			t.Fatalf("expected %s, got %s", want, r.S("stages"))
		}
	}
	change(nil, false)
	change(Row{"in_flow": gb - 1}, false)
	changes("")
	sentinel := errors.New("rollback")
	if e := x.ledger(func(l *billing.Ledger) error {
		if e := l.Apply(l.Owner, Row{"in_flow": 6 * gb}, false); e != nil {
			return e
		}
		return sentinel
	}); !errors.Is(e, sentinel) {
		t.Fatal(e)
	}
	changes("")
	for i, used := range []int64{gb, 4 * gb, 6*gb - 1, 6 * gb} {
		change(Row{"in_flow": used}, false)
		changes([]string{"1", "1,2", "1,2", "1,2,4"}[i])
	}
	change(nil, false)
	changes("1,2,4")
	x.exec("DELETE FROM telegram_reminder_state")
	x.exec("UPDATE user SET flow=6,in_flow=0 WHERE id=?", x.uid)
	change(nil, false)
	change(Row{"in_flow": 5 * gb}, false)
	x.exec("UPDATE telegram_reminder_event SET status='SENT'")
	change(Row{"flow": 7}, false)
	changes("1,2")
	change(Row{"flow": 11}, false)
	change(Row{"flow": 5}, false)
	changes("1,2,1,2,4")
	change(Row{"flow": 6}, false)
	changes("1,2,2")
	change(Row{"flow": 5}, false)
	changes("1,2,2,4")
}

func TestReminderDormantRenewal(t *testing.T) {
	x := newBotFixture(t, "calendar_renew")
	// Expire the account 12 hours before the first of a month. Exercise a
	// manual refill before midnight, then a scheduled one across midnight.
	now := time.Now().In(billing.Zone)
	boundary := time.Date(now.Year(), now.Month()+2, 1, 0, 0, 0, 0, billing.Zone)
	from := boundary.AddDate(0, -1, 0).UnixMilli()
	x.exec("UPDATE billing_balance_state SET period_id=?,next_reset_at=? WHERE subject_kind='user' AND subject_id=?", from, boundary.UnixMilli(), x.uid)
	x.exec("UPDATE billing_period SET period_id=?,end_at=?,reset_day=1 WHERE subject_kind='user' AND subject_id=?", from, boundary.UnixMilli(), x.uid)
	for _, automatic := range []bool{false, true} {
		x.exec("DELETE FROM telegram_reminder_state")
		x.exec("UPDATE user SET status=1,flow=2,in_flow=?,exp_time=?,telegram_notify_enabled=1,flow_reset_time=1,settled_period=200001 WHERE id=?", int64(2<<30), boundary.Add(-12*time.Hour).UnixMilli(), x.uid)
		if e := x.ledger(func(l *billing.Ledger) error {
			l.Now = boundary.Add(-36 * time.Hour)
			if err := l.Reconcile(); err != nil {
				return err
			}
			l.Now = boundary.Add(-6 * time.Hour)
			if err := l.Expire(l.Owner); err != nil {
				return err
			}
			var e error
			if automatic {
				l.Now = boundary.Add(6 * time.Hour)
				e = l.Settle(l.Owner, nil)
			} else {
				e = l.Apply(l.Owner, Row{"in_flow": 0, "out_flow": 0}, true)
			}
			if e != nil {
				return e
			}
			if e = l.Apply(l.Owner, Row{"exp_time": l.Now.UnixMilli() + 10*dayMS, "status": 1}, false); e != nil {
				return e
			}
			if e = l.Reconcile(); e != nil {
				return e
			}
			return l.Reconcile()
		}); e != nil {
			t.Fatal(e)
		}
		if x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE cycle_no=2 AND stage=2 AND status='PENDING'") != 1 || x.int("SELECT cycle_no FROM telegram_reminder_state WHERE metric='FLOW'") != 2 {
			t.Error("lost or duplicated refill after renewal", automatic)
		}
	}
}

func TestReminderWorker(t *testing.T) {
	x := newBotFixture(t, "calendar_worker")
	x.exec("UPDATE user SET exp_time=?,flow=6 WHERE id=?", millis()+4600, x.uid)
	x.subscribe()
	expiry := x.int("SELECT exp_time FROM user WHERE id=?", x.uid)
	x.worker("billing", 15*time.Second, x.accounts)
	x.startNotifications()
	defer x.Close()
	await := func(want int64, start int64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(x.ctx, time.Until(time.UnixMilli(start+2000)))
		defer cancel()
		for {
			if int64(x.sent.Load()) >= want {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("event %d missed deadline", want)
			case <-time.After(15 * time.Millisecond):
			}
		}
		lag := millis() - start
		if lag < 0 || lag >= 2000 {
			t.Fatalf("event %d latency %d", want, lag)
		}
		t.Logf("event=%d lag_ms=%d", want, lag)
	}
	await(1, millis())
	time.Sleep(1010 * time.Millisecond)
	if e := x.ledger(func(l *billing.Ledger) error { return l.Apply(l.Owner, Row{"in_flow": int64(1 << 30)}, false) }); e != nil {
		t.Fatal(e)
	}
	await(2, millis())
	await(3, expiry)
}

func TestReminderFairness(t *testing.T) {
	x := newBotFixture(t, "calendar_fair")
	n := x.node("local", "192.0.2.4").I("id")
	for i := 0; i < 75; i++ {
		id := x.exec("INSERT INTO tunnel(created_time,updated_time,flow,in_ip,in_node_id,out_ip,out_node_id,name,status,type) VALUES(1,1,2,'192.0.2.4',?,'192.0.2.4',?,?,1,1)", n, n, fmt.Sprint("alert-", i))
		x.exec("INSERT INTO user_tunnel(exp_time,flow,flow_reset_time,num,status,tunnel_id,user_id) VALUES(?,4,1,1,1,?,?)", millis()+dayMS, id, x.uid)
	}
	x.subscribe()
	if err := x.ledger(func(l *billing.Ledger) error { return l.Reconcile() }); err != nil {
		t.Fatal(err)
	}
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event") != 150 {
		t.Fatal("grant duplicates")
	}
	uid := x.exec("INSERT INTO user(created_time,exp_time,flow,flow_reset_time,num,pwd,role_id,status,user,telegram_notify_enabled,telegram_chat_id) VALUES(?,?,4,1,1,'test',1,1,'other',1,'765432')", millis(), millis()+14*dayMS)
	if e := x.accounts(x.ctx); e != nil {
		t.Fatal(e)
	}
	if x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE user_id=?", uid) != 1 {
		t.Fatal("second account")
	}
	if err := x.bot.Deliver(x.ctx); err != nil {
		t.Fatal(err)
	}
	if x.sent.Load() != 2 || x.int("SELECT COUNT(*) FROM telegram_reminder_event WHERE user_id=? AND status='SENT'", uid) != 1 {
		t.Error("one user's grant fan-out starved a second account")
	}
}
