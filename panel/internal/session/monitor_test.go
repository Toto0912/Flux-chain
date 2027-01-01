package session

import (
	"context"
	"net"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/gorilla/websocket"
)

// Hold the first post-handshake write until the test releases it, without
// relying on the machine-specific socket buffer size.
type slowMonitor struct {
	net.Listener
	started, release chan struct{}
}
type slowConn struct {
	net.Conn
	listener *slowMonitor
	upgraded bool
	wait     sync.Once
}

func (l *slowMonitor) Accept() (net.Conn, error) {
	c, e := l.Listener.Accept()
	if e != nil {
		return nil, e
	}
	return &slowConn{Conn: c, listener: l}, nil
}
func (c *slowConn) Write(p []byte) (int, error) {
	if c.upgraded {
		c.wait.Do(func() { close(c.listener.started); <-c.listener.release })
	}
	c.upgraded = true
	return c.Conn.Write(p)
}
func TestMonitorIsolation(t *testing.T) {
	l := newLab(t)
	a := l.open(t, wire.Features())
	a.ready(t)
	var revoke atomic.Bool
	m := &Monitor{Hub: l.hub, Authorize: func(_ context.Context, key string) bool { return !revoke.Load() && key == "admin" }}
	slow := httptest.NewUnstartedServer(m)
	listener := &slowMonitor{slow.Listener, make(chan struct{}), make(chan struct{})}
	slow.Listener = listener
	slow.Start()
	defer slow.Close()
	defer close(listener.release)
	connect := func(server *httptest.Server) *websocket.Conn {
		c, _, err := websocket.DefaultDialer.Dial("ws"+server.URL[4:]+"/?type=0&ticket="+m.Issue("admin"), nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	stuck := connect(slow)
	defer stuck.Close()
	select {
	case <-listener.started:
	case <-time.After(2 * time.Second):
		t.Fatal("no active monitor write")
	}
	other := httptest.NewServer(m)
	defer other.Close()
	live := connect(other)
	defer live.Close()
	live.SetReadDeadline(time.Now().Add(1200 * time.Millisecond))
	var status message
	if err := live.ReadJSON(&status); err != nil || status.Type != "status" {
		t.Fatal("monitor stalled", status, err)
	}
	if status.Version != "v2" {
		t.Fatal("live version is missing in monitor response", status)
	}
	revoke.Store(true)
	live.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := live.ReadMessage(); err == nil {
		t.Fatal("monitor survived revocation")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("revocation not enforced")
	}
}
