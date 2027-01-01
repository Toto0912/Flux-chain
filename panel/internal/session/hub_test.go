package session

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
	"github.com/gorilla/websocket"
)

const testSecret = "only-a-fixture"

type lab struct {
	server   *httptest.Server
	hub      *Hub
	c        *wire.AESCrypto
	accepted atomic.Int32
	allow    atomic.Bool
}
type agent struct {
	*lab
	conn *websocket.Conn
	s    wire.Session
}

func newLab(t *testing.T) *lab {
	l := &lab{}
	l.allow.Store(true)
	l.c, _ = wire.NewAESCrypto(testSecret)
	l.hub = New(Hooks{
		Authenticate: func(_ context.Context, secret string) (Identity, error) {
			if secret != testSecret {
				return Identity{}, errors.New("secret")
			}
			return Identity{22, 300, "key1"}, nil
		},
		Admit: func(_ context.Context, _ Identity, h wire.Hello) (wire.Admission, error) {
			return wire.Admission{Active: l.allow.Load()}, nil
		},
		Report: func(ctx context.Context, i Info, r wire.Report) Result {
			l.accepted.Add(1)
			return Result{Status: 200, Body: []byte("ok")}
		},
	})
	m := http.NewServeMux()
	l.hub.Register(m)
	m.Handle("/system-info", &Monitor{Hub: l.hub, Authorize: func(_ context.Context, token string) bool { return token == "admin" }})
	l.server = httptest.NewServer(m)
	t.Cleanup(func() { l.hub.Close(); l.server.Close() })
	return l
}
func headers() http.Header {
	h := make(http.Header)
	h.Set(wire.ProtocolHeader, "2")
	h.Set(wire.SecretHeader, testSecret)
	return h
}
func (l *lab) open(t *testing.T, features []string) *agent {
	c, resp, err := websocket.DefaultDialer.Dial("ws"+l.server.URL[4:]+wire.Socket, headers())
	if err != nil {
		t.Fatal(err)
	}
	s, err := wire.ReadSession(resp.Header)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	a := &agent{l, c, s}
	hello := wire.Hello{Major: 2, Challenge: wire.ID(), Session: s, Features: features, Agent: "v2", Startup: wire.Startup{State: "new"}}
	a.send(t, hello)
	return a
}
func (a *agent) send(t *testing.T, v any) {
	b, err := wire.Encode(a.c, v, wire.ReplyLimit)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.conn.WriteMessage(websocket.TextMessage, b); err != nil {
		t.Fatal(err)
	}
}
func (a *agent) read(t *testing.T, out any) {
	t.Helper()
	a.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, b, err := a.conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.Unseal(a.c, b, wire.CommandLimit, out); err != nil {
		t.Fatal(err)
	}
}
func (a *agent) ready(t *testing.T) {
	var permit wire.Admission
	a.read(t, &permit)
	a.send(t, wire.Ready{InstanceID: "test-instance", Session: a.s, Major: 2, Challenge: permit.Challenge, Active: permit.Active, History: permit.History})
	waitFor(t, func() bool { i, ok := a.hub.Info(22); return ok && i.ID == a.s.ID })
}
func waitFor(t *testing.T, p func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		if p() {
			return
		}
		time.Sleep(time.Millisecond * 5)
	}
	t.Fatal("condition not met")
}
func (a *agent) report(t *testing.T, r wire.Report) int {
	b, _ := wire.Encode(a.c, r, 4096)
	req, _ := http.NewRequest("POST", a.server.URL+wire.Settle, bytes.NewReader(b))
	req.Header = headers()
	req.Header.Set(wire.SessionHeader, a.s.ID)
	req.Header.Set(wire.RequestHeader, r.ID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}
func TestAdmissionSessionFencingAndReplay(t *testing.T) {
	l := newLab(t)
	a := l.open(t, wire.Features())
	a.ready(t)
	for _, p := range []string{"/system-info?type=1&secret=x", "/system-info?type=0&secret=nonadmin", wire.Socket + "?secret=" + testSecret} {
		c, _, err := websocket.DefaultDialer.Dial("ws"+l.server.URL[4:]+p, headers())
		if err == nil {
			c.Close()
			t.Errorf("accepted %s", p)
		}
	}
	for _, p := range []string{"/flow/upload", "/flow/config", "/flow/usage-v2", wire.Config, wire.Upload, wire.Usage, wire.Settle} {
		res, err := http.Post(l.server.URL+p, "application/json", strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode < 400 {
			t.Fatal(p)
		}
	}
	for _, version := range [][]string{nil, {"1"}, {"1", "2"}, {"2", "2"}} {
		h := headers()
		h.Del(wire.ProtocolHeader)
		for _, v := range version {
			h.Add(wire.ProtocolHeader, v)
		}
		if c, _, err := websocket.DefaultDialer.Dial("ws"+l.server.URL[4:]+wire.Socket, h); err == nil {
			c.Close()
			t.Fatal("accepted invalid version")
		}
	}
	wrong := l.open(t, []string{"encryptedCommands"})
	wrong.conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := wrong.conn.ReadMessage(); err == nil {
		t.Fatal("missing mandatory role")
	}
	b := l.open(t, wire.Features())
	r := wire.NewReport(a.s.ID, wire.Settle, json.RawMessage(`{"n":"1_1_1_tcp","u":1}`))
	if a.report(t, r) != 200 || a.report(t, r) != 409 || l.accepted.Load() != 1 {
		t.Fatal("replay or partial handshake took over")
	}
	old := l.hub.get(22)
	done := make(chan error, 1)
	go func() {
		done <- l.hub.Call(context.Background(), 22, a.s.ID, "TcpPing", map[string]int{"port": 443}, nil)
	}()
	var cmd wire.CommandMessage
	a.read(t, &cmd)
	b.ready(t)
	if !errors.Is(<-done, ErrUnknown) {
		t.Fatal("missing disconnect")
	}
	old.mu.Lock()
	n := len(old.pending)
	old.mu.Unlock()
	if n != 0 || a.report(t, r) == 200 || b.report(t, r) == 200 || l.accepted.Load() != 1 {
		t.Fatal("stale session retained authority")
	}
	a.conn.Close()
	if info, _ := l.hub.Info(22); info.ID != b.s.ID {
		t.Fatal("old close disconnected new peer")
	}
	l.allow.Store(false)
	inactive := l.open(t, wire.Features())
	var denied wire.Admission
	inactive.read(t, &denied)
	if denied.Active {
		t.Fatal("expected read-only handshake")
	}
	inactive.send(t, wire.Ready{Session: inactive.s, Major: 2, Challenge: denied.Challenge, Active: false})
	inactive.conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := inactive.conn.ReadMessage(); err == nil {
		t.Fatal("inactive session displaced an active peer")
	}
	if info, ok := l.hub.Info(22); !ok || info.ID != b.s.ID || !info.Active {
		t.Fatal("lost active peer")
	}
	b.conn.Close()
	waitFor(t, func() bool { _, ok := l.hub.Info(22); return !ok })
	c := l.open(t, wire.Features())
	c.ready(t)
	if c.report(t, wire.NewReport(c.s.ID, wire.Settle, r.Data)) == 200 || l.hub.Call(context.Background(), 22, c.s.ID, "SetProtocol", map[string]int{"tls": 1}, nil) == nil {
		t.Fatal("maintenance executed business")
	}
}
func (a *agent) response(t *testing.T, q wire.CommandMessage, data any, kind string) {
	a.send(t, wire.CommandResponse{WireMajor: 2, IssuedAt: time.Now().UnixMilli(), ControlSession: q.ControlSession, Type: q.Type + "Response", RequestId: q.RequestId, Success: kind == "", ErrorKind: kind, Data: data, Message: "result"})
}
func TestActivateTimeoutInspectAndBusy(t *testing.T) {
	l := newLab(t)
	a := l.open(t, wire.Features())
	a.ready(t)
	b, err := os.ReadFile("../../../tests/contracts/nft/activate/cross-node-first-deploy/request.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct{ Data nft.PlanRequest }
	if json.Unmarshal(b, &f) != nil {
		t.Fatal("fixture")
	}
	q := f.Data
	q.SessionID = a.s.ID
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- l.hub.Call(ctx, 22, a.s.ID, "NftActivatePlan", q, nil) }()
	var cmd wire.CommandMessage
	a.read(t, &cmd)
	if cmd.Type != "NftActivatePlan" || cmd.Validate(a.s.ID, wire.Features()) != nil {
		t.Fatal(cmd.Type)
	}
	if err := <-done; !errors.Is(err, ErrUnknown) {
		t.Fatal("lost receipt classified as definite", err)
	}
	var receipt nft.PlanReceipt
	go func() { done <- l.hub.Call(context.Background(), 22, a.s.ID, "NftInspectPlan", q, &receipt) }()
	var next wire.CommandMessage
	a.read(t, &next)
	if next.Type != "NftInspectPlan" || next.RequestId == cmd.RequestId {
		t.Fatal("replayed mutation")
	}
	a.response(t, cmd, nft.PlanReceipt{Phase: "STALE"}, "")
	a.response(t, next, nil, "BUSY")
	a.read(t, &next)
	a.response(t, next, nft.PlanReceipt{Phase: "ACTIVE", Success: true}, "")
	if err := <-done; err != nil || receipt.Phase != "ACTIVE" {
		t.Fatal("missing inspection", err)
	}
	go func() { done <- l.hub.Call(context.Background(), 22, a.s.ID, "NftInspectPlan", q, nil) }()
	for range 2 {
		var busy wire.CommandMessage
		a.read(t, &busy)
		a.response(t, busy, nil, "BUSY")
	}
	if err := <-done; err == nil || !strings.Contains(err.Error(), "BUSY") {
		t.Fatal(err)
	}
}
func TestQueueAndUnsupported(t *testing.T) {
	l := newLab(t)
	a := l.open(t, slices.DeleteFunc(wire.Features(), func(k string) bool { return k == "nftDomainV1" }))
	a.ready(t)
	if err := l.hub.Call(context.Background(), 22, "", "NftCheckDomainTargets", struct{}{}, nil); err == nil || err.Error() != "PRE_SEND_UNSUPPORTED" {
		t.Fatal(err)
	}
	p := newPeer(nil, a.hub.get(22).info, "", 1, l.c)
	for i := 0; i < cap(p.queue[wire.Probe]); i++ {
		p.queue[wire.Probe] <- delivery{}
	}
	op, _ := wire.Lookup("TcpPing")
	if _, err := p.call(context.Background(), op, wire.TcpPingRequest{IP: "192.0.2.1", Port: 80}); fmt.Sprint(err) != "PRE_SEND_BUSY" || len(p.pending) > 0 {
		t.Fatal(err)
	}
}
