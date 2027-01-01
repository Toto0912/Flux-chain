//go:build dbtest

package httpapi

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func TestReadOnlyBotMenus(t *testing.T) {
	x := newBotFixture(t, "menu")
	node := x.node("Node<JP>&1", "203.0.113.1")
	id := node.I("id")
	exit := x.node("Next", "203.0.113.4").I("id")
	x.adminAPI("forward-chain/create", Row{"name": "Chain<Alpha>", "inNodeId": id, "protocol": "tcp", "remoteAddr": "1.1.1.1:443,example.net:88", "hops": []Row{{"nodeIds": []int64{exit}}}}, 0)
	x.exec("UPDATE node SET version='2.0.0',secret='private_node_value' WHERE id=?", id)
	for i := 1; i <= 9; i++ {
		tid := x.tunnel(fmt.Sprintf("VIP-Tunnel-%d", i), id, 0)
		sid := x.exec("INSERT INTO speed_limit(name,speed,tunnel_id,tunnel_name,created_time,status) VALUES('100M',100,?,'VIP',1,1)", tid)
		x.exec("INSERT INTO user_tunnel(exp_time,flow,flow_reset_time,num,status,tunnel_id,user_id,speed_id) VALUES(?,4,1,1,1,?,?,?)", millis()+dayMS, tid, x.uid, sid)
	}
	x.exec("UPDATE user SET user='alice_pro' WHERE id=?", x.uid)
	x.exec("INSERT INTO user(created_time,exp_time,flow,flow_reset_time,num,pwd,role_id,status,user) VALUES(?,?,4,1,1,'private_pwd_value',1,1,'bob_alice')", millis(), millis()+14*dayMS)
	x.adminAPI("telegram/admin/config/update", botEdit(x.adminAPI("telegram/admin/config", nil, 0).row(), Row{"enabled": true, "adminChatId": "-100555666", "botUrl": "https://t.me/candidate", "nodeOfflineMinutes": 2}), 0)
	c := x.config()
	var mu sync.Mutex
	var replies []Row
	var admin atomic.Bool
	httpMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/getChatMember") {
			role := "member"
			if admin.Load() {
				role = "administrator"
			}
			fmt.Fprintf(w, `{"ok":true,"result":{"status":%q}}`, role)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/sendMessage") || strings.HasSuffix(r.URL.Path, "/editMessageText") {
			var req Row
			body, _ := io.ReadAll(r.Body)
			if err := wire.Decode(body, &req); err != nil {
				t.Error(err)
			}
			mu.Lock()
			replies = append(replies, req)
			mu.Unlock()
		}
		io.WriteString(w, `{"ok":true,"result":true}`)
	}))
	defer httpMock.Close()
	target, _ := url.Parse(httpMock.URL)
	x.bot.Client.Transport = loopback{target}
	check := func(private bool, cmd string, requires, excludes []string) {
		t.Helper()
		sender, chat := int64(88888), Row{"type": "supergroup", "id": -100555666}
		if private {
			sender, chat = 123457, Row{"type": "private", "id": 123457}
		}
		msg := Row{"chat": chat, "from": Row{"id": sender}, "text": cmd, "message_id": 49}
		u := Row{"message": msg}
		if strings.HasPrefix(cmd, "cb:") {
			u = Row{"callback_query": Row{"message": msg, "from": msg["from"], "data": cmd, "id": "button"}}
		}
		if e := x.bot.Handle(x.ctx, c, u); e != nil {
			t.Fatal(e)
		}
		mu.Lock()
		defer mu.Unlock()
		defer func() { replies = nil }()
		if requires == nil {
			if len(replies) != 0 {
				t.Errorf("unexpected reply %s", cmd)
			}
			return
		}
		if len(replies) != 1 {
			t.Errorf("missing response %s", cmd)
			return
		}
		body, _ := json.Marshal(replies[0]["reply_markup"])
		view := replies[0].S("text") + string(body)
		if len([]rune(replies[0].S("text"))) > 4096 {
			t.Error("message too long")
		}
		if strings.Contains(cmd, "forwards") || cmd == "/chains" || strings.Contains(cmd, "nodes@") {
			t.Log(cmd, replies[0].S("text"))
		}
		for _, term := range requires {
			if !strings.Contains(view, term) {
				t.Errorf("command %s missing %q", cmd, term)
			}
		}
		for _, term := range append(excludes, "private_node_value", "private_pwd_value", "203.0.113.1", "1.1.1.1") {
			if strings.Contains(view, term) {
				t.Errorf("command %s included %q", cmd, term)
			}
		}
	}
	tid := x.int("SELECT MIN(id) FROM tunnel")
	other := x.int("SELECT id FROM user WHERE user='bob_alice'")
	for i := 1; i <= 14; i++ {
		name := fmt.Sprintf("业务-%02d", i)
		if i == 2 {
			name += strings.Repeat("长", 85)
		}
		rid := x.rule(tid, name, 14000+i)
		if i == 1 {
			x.exec("UPDATE forward SET in_flow=1048576,out_flow=2097152 WHERE id=?", rid)
		}
		if i == 7 || i == 12 {
			x.exec("UPDATE forward SET status=0 WHERE id=?", rid)
		}
		if i == 13 {
			x.exec("UPDATE forward SET status=-1 WHERE id=?", rid)
		}
		if i == 14 {
			x.exec("UPDATE forward SET user_id=?,in_flow=7340032 WHERE id=?", other, rid)
		}
	}
	check(false, "/nodes", nil, nil)
	admin.Store(true)
	check(false, "/nodes@candidate", []string{"在线 2/2", "Node&lt;JP&gt;&amp;1", "203.0.*.*", "11000-32000", "2.0.0"}, nil)
	check(false, "/chains", []string{"运行中 1/1", "Chain&lt;Alpha&gt;", "1.1.*.*:443 (+1)", "Node&lt;JP&gt;", "tcp"}, nil)
	detail := fmt.Sprintf("cb:adm:u:%d:p:1:", x.uid)
	check(false, "/users", []string{"alice_pro", "bob_alice", detail + "1"}, nil)
	check(false, detail+"1", []string{"已分配隧道权限（9）", "双向", "100M (100 Mbps)", "VIP-Tunnel-6", detail + "2", "cb:adm:users:1"}, []string{"VIP-Tunnel-7"})
	check(false, "/find", []string{"/find 用户名关键词"}, nil)
	check(false, "/find pro", []string{"已分配隧道权限（9）", "alice_pro", "VIP-Tunnel-6"}, []string{"bob_alice"})
	check(false, "/find alice", []string{"alice_pro", "bob_alice"}, nil)
	check(true, "/account", []string{"第 1/2 页", "VIP-Tunnel-8", "cb:usr:account:2"}, []string{"VIP-Tunnel-9", "bob_alice"})
	check(true, "cb:usr:account:2", []string{"第 2/2 页", "VIP-Tunnel-9"}, []string{"VIP-Tunnel-8"})
	check(true, detail+"1", nil, nil)
	for i, cmd := range []string{"/forwards", "cb:usr:forwards:2", "cb:usr:forwards:3"} {
		require := []string{"共 13 条", "运行中 10", "暂停 2", "3.00 MiB", fmt.Sprintf("第 %d/3 页", i+1), fmt.Sprintf("业务-%02d", i*6+1)}
		if i == 0 {
			require = append(require, "合计 3.00 MiB")
		}
		check(true, cmd, require, []string{"业务-14", "bob_alice", "10.00 MiB"})
	}
	if x.int("SELECT SUM(in_flow+out_flow) FROM forward WHERE user_id=?", x.uid) != 3145728 {
		t.Fatal("menu changed usage")
	}
	check(true, "/nodes", []string{"alice_pro"}, []string{"Node", "VIP-Tunnel", "bob_alice"})
}
