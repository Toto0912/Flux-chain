//go:build dbtest

package httpapi

import (
	"database/sql"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/gorilla/websocket"
)

func TestCalendarConcurrent(t *testing.T) {
	x := site(t, "billing")
	u := x.uid
	x.exec("UPDATE user SET in_flow=900,out_flow=10,settled_period=202401,flow_reset_time=31 WHERE id=?", u)
	x.exec("DELETE FROM billing_balance_state WHERE subject_kind='user' AND subject_id=?", u)
	x.exec("DELETE FROM billing_period WHERE subject_kind='user' AND subject_id=?", u)
	if e := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		l, e := billing.Lock(x.ctx, tx, u)
		if e != nil {
			return e
		}
		return billing.InitSubject(x.ctx, tx, l.Owner, time.Date(2024, 1, 31, 0, 0, 0, 0, billing.Zone).UnixMilli())
	}); e != nil {
		t.Fatal(e)
	}
	arrivals := make(chan error, 12)
	for range 12 {
		go func() {
			arrivals <- x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
				l, e := billing.Lock(x.ctx, tx, u)
				if e != nil {
					return e
				}
				l.Now = time.Date(2024, 2, 29, 0, 0, 1, 0, billing.Zone)
				if e = l.Settle(l.Owner, nil); e != nil {
					return e
				}
				return l.Apply(l.Owner, Row{"in_flow": l.Owner.I("in_flow") + 1}, false)
			})
		}()
	}
	for range 12 {
		if err := <-arrivals; err != nil {
			t.Fatal(err)
		}
	}
	r := x.one("SELECT * FROM user WHERE id=?", u)
	if r.I("in_flow") != 12 || r.I("out_flow") != 0 || r.I("settled_period") != 202402 {
		t.Fatal("multiple settlement or lost report")
	}
	if e := x.DB.Tx(x.ctx, func(tx *sql.Tx) error {
		l, e := billing.Lock(x.ctx, tx, u)
		if e != nil {
			return e
		}
		l.Now = time.Date(2024, 3, 20, 0, 0, 1, 0, billing.Zone)
		next := int64(2)
		if e = l.Settle(l.Owner, &next); e != nil {
			return e
		}
		if l.Owner.I("settled_period") != 202403 || l.Owner.I("in_flow") != 12 {
			return errors.New("reset day change debited history")
		}
		return l.Apply(l.Owner, Row{"flow_reset_time": 2}, false)
	}); e != nil {
		t.Fatal(e)
	}
	// A first-touch fixture predates the v2 state. Clearing the display
	// month alone must never cancel an existing scheduled boundary.
	x.exec("DELETE FROM billing_balance_state WHERE subject_kind='user' AND subject_id=?", u)
	x.exec("DELETE FROM billing_period WHERE subject_kind='user' AND subject_id=?", u)
	x.exec("UPDATE user SET settled_period=NULL WHERE id=?", u)
	if e := x.accounts(x.ctx); e != nil {
		t.Fatal(e)
	}
	if x.int("SELECT in_flow FROM user WHERE id=?", u) != 12 {
		t.Fatal("first touch cleared usage")
	}
	x.lastHour.Store(0)
	if e := x.accounts(x.ctx); e != nil {
		t.Fatal(e)
	}
	if x.int("SELECT COUNT(*) FROM statistics_flow WHERE user_id=?", u) != 1 {
		t.Fatal("duplicate hour")
	}
	n := x.node("test", "192.0.2.2")
	tid := x.tunnel("port", n.I("id"), 0)
	g := x.grant(tid)
	fid := x.rule(tid, "limit", 13000)
	x.adminAPI("tunnel/user/update", grantEdit(x.uid, g.I("id"), "flow", g["flow"], 0), 0)
	if x.int("SELECT status FROM forward WHERE id=?", fid) != -2 {
		t.Fatal("over quota still active")
	}
	x.exec("UPDATE user SET exp_time=1 WHERE id=?", u)
	if e := x.accounts(x.ctx); e != nil {
		t.Fatal(e)
	}
	if x.int("SELECT status FROM user WHERE id=?", u) != 0 {
		t.Fatal("account still enabled")
	}
}
func TestMonitorAuthentication(t *testing.T) {
	x := site(t, "monitor")
	server := httptest.NewServer(x.App)
	defer server.Close()
	base := "ws" + strings.TrimPrefix(server.URL, "http") + "/system-info?type=0&secret="
	for _, token := range []string{"", x.user} {
		c, res, e := websocket.DefaultDialer.Dial(base+url.QueryEscape(token), nil)
		if e == nil || c != nil || res == nil || res.StatusCode != 403 {
			t.Fatal("unauthorized monitor")
		}
		res.Body.Close()
	}
	x.member("node/monitor-ticket", nil, 403)
	ticket := x.adminAPI("node/monitor-ticket", nil, 0).row().S("ticket")
	endpoint := strings.TrimSuffix(base, "secret=") + "ticket=" + url.QueryEscape(ticket)
	c, _, e := websocket.DefaultDialer.Dial(endpoint, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if _, res, err := websocket.DefaultDialer.Dial(endpoint, nil); err == nil || res == nil || res.StatusCode != 403 {
		t.Fatal("ticket replay accepted")
	}
	x.exec("UPDATE user SET status=0 WHERE role_id=0")
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, _, e = c.ReadMessage()
	if e == nil || strings.Contains(fmt.Sprint(e), "timeout") {
		t.Fatal("session not invalidated", e)
	}
}
