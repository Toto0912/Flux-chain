package session

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/gorilla/websocket"
)

// Monitor holds the most recent, non-sensitive sample. Clients pull a
// snapshot at their own pace. They never share a writer or queue with RPC.
type Monitor struct {
	Hub       *Hub
	Done      <-chan struct{}
	tickets   map[string]monitorTicket
	Authorize func(context.Context, string) bool
	mu        sync.Mutex
	samples   map[int64]sample
}
type sample struct {
	session string
	info    wire.SystemInfo
}
type message struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	Data    any    `json:"data"`
	Version string `json:"version,omitempty"`
}

func (m *Monitor) Observe(i Info, b json.RawMessage) {
	ev, err := wire.ParseEvent(b)
	if err != nil || ev.Info == nil {
		return
	}
	info := *ev.Info
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.samples == nil {
		m.samples = map[int64]sample{}
	}
	m.samples[i.NodeID] = sample{i.ID, info}
}

// The browser redeems a short-lived one-use ticket. The actual credential
// stays on the server and is rechecked throughout the connection.
type monitorTicket struct {
	token   string
	expires time.Time
}

func (m *Monitor) Issue(token string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	if m.tickets == nil {
		m.tickets = make(map[string]monitorTicket)
	}
	for k, v := range m.tickets {
		if !v.expires.After(now) {
			delete(m.tickets, k)
		}
	}
	if len(m.tickets) >= 256 || token == "" {
		return ""
	}
	key := wire.ID()
	m.tickets[key] = monitorTicket{token, now.Add(20 * time.Second)}
	return key
}
func (m *Monitor) take(id string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := m.tickets[id]
	delete(m.tickets, id)
	if !v.expires.After(time.Now()) {
		return ""
	}
	return v.token
}
func (m *Monitor) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if r.Method != "GET" || len(q) != 2 || len(q["type"]) != 1 || q.Get("type") != "0" || len(q["ticket"]) != 1 || q.Get("ticket") == "" || len(r.Header.Values(wire.SecretHeader)) > 0 || len(r.Header.Values(wire.ProtocolHeader)) > 0 || m.Authorize == nil {
		http.Error(w, "forbidden", 403)
		return
	}
	token := m.take(q.Get("ticket"))
	if token == "" || !m.Authorize(r.Context(), token) {
		http.Error(w, "forbidden", 403)
		return
	}
	u := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	conn, err := u.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(256)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	old := map[int64]string{}
	send := func(id int64, kind string, data any, version string) bool {
		conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
		return conn.WriteJSON(message{ID: strconv.FormatInt(id, 10), Type: kind, Data: data, Version: version}) == nil
	}
	for {
		current := map[int64]string{}
		for _, info := range m.Hub.Online() {
			if !info.Active {
				continue
			}
			id := info.NodeID
			current[id] = info.ID
			if old[id] != info.ID && !send(id, "status", 1, info.Hello.Agent) {
				return
			}
			m.mu.Lock()
			s := m.samples[id]
			m.mu.Unlock()
			if s.session == info.ID && !send(id, "info", s.info, info.Hello.Agent) {
				return
			}
		}
		for id := range old {
			if current[id] == "" && !send(id, "status", 0, "") {
				return
			}
		}
		old = current
		select {
		case <-m.Done:
			return
		case <-done:
			return
		case <-r.Context().Done():
			return
		case <-tick.C:
			if !m.Authorize(r.Context(), token) {
				return
			}
		}
	}
}
