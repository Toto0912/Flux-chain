// Package session owns authenticated node connections. A handshake in progress
// has no authority to displace an active session or acknowledge accounting.
package session

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/gorilla/websocket"
)

type Identity struct {
	ID  int64
	DNS int
	// Generation must change when credentials or administrative access change.
	Generation string
}

type Result struct {
	Status     int
	Body       []byte
	RolledBack bool
}

type Hooks struct {
	History      func(context.Context, wire.Site, wire.ReclaimReceipt) error
	Survey       func(int64) (batch string, awaitingApproval bool)
	Authenticate func(context.Context, string) (Identity, error)
	Admit        func(context.Context, Identity, wire.Hello) (wire.Admission, error)
	Report       func(context.Context, Info, wire.Report) Result
	Event        func(Info, wire.Report)
	Changed      func(Info, bool)
}

type Info struct {
	Instance string
	wire.Session
	Hello     wire.Hello
	Active    bool
	Connected time.Time
}
type Hub struct {
	hooks  Hooks
	mu     sync.RWMutex
	peers  map[int64]*peer
	serial atomic.Uint64
	closed bool
}

func New(h Hooks) *Hub { return &Hub{hooks: h, peers: make(map[int64]*peer)} }
func (h *Hub) Register(m *http.ServeMux) {
	m.HandleFunc("GET "+wire.Socket, h.connect)
	for _, path := range []string{wire.Config, wire.Settle} {
		m.HandleFunc("POST "+path, h.report)
	}
}
func (h *Hub) get(id int64) *peer {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.peers[id]
}
func (h *Hub) Info(id int64) (Info, bool) {
	if p := h.get(id); p != nil {
		return p.info, true
	}
	return Info{}, false
}
func (h *Hub) Online() []Info {
	h.mu.RLock()
	defer h.mu.RUnlock()
	result := make([]Info, 0, len(h.peers))
	for _, p := range h.peers {
		result = append(result, p.info)
	}
	return result
}
func (h *Hub) Drop(id int64) {
	if p := h.get(id); p != nil {
		h.remove(p)
	}
}
func (h *Hub) Close() {
	h.mu.Lock()
	h.closed = true
	peers := h.peers
	h.peers = make(map[int64]*peer)
	h.mu.Unlock()
	for _, p := range peers {
		p.stop()
	}
}
func (h *Hub) remove(p *peer) {
	h.mu.Lock()
	current := h.peers[p.info.NodeID] == p
	if current {
		delete(h.peers, p.info.NodeID)
	}
	h.mu.Unlock()
	p.stop()
	if current && h.hooks.Changed != nil {
		h.hooks.Changed(p.info, false)
	}
}
func (h *Hub) auth(r *http.Request) (Identity, string, error) {
	secret := wire.Single(r.Header, wire.SecretHeader)
	if r.URL.RawQuery != "" || len(r.Header.Values("Authorization")) != 0 || wire.Single(r.Header, wire.ProtocolHeader) != wire.Version || secret == "" || h.hooks.Authenticate == nil {
		return Identity{}, "", wire.ErrInvalid
	}
	id, err := h.hooks.Authenticate(r.Context(), secret)
	if err != nil || id.ID <= 0 || id.DNS < 30 || id.DNS > 3600 {
		return Identity{}, "", wire.ErrInvalid
	}
	return id, secret, nil
}
func (h *Hub) connect(w http.ResponseWriter, r *http.Request) {
	ident, secret, err := h.auth(r)
	if err != nil || r.Method != "GET" || h.hooks.Admit == nil || len(r.Header.Values(wire.SessionHeader)) != 0 || len(r.Header.Values("Origin")) != 0 {
		http.Error(w, "v2 node authentication required", 401)
		return
	}
	s := wire.Session{NodeID: ident.ID, ID: wire.ID(), DNS: ident.DNS}
	serial := h.serial.Add(1)
	up := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	headers := s.Headers()
	var batch string
	if h.hooks.Survey != nil {
		batch, _ = h.hooks.Survey(ident.ID)
	}
	if batch != "" {
		if !wire.ValidBatch(batch) {
			http.Error(w, "invalid maintenance batch", 503)
			return
		}
		headers.Set(wire.BatchHeader, batch)
	}
	conn, err := up.Upgrade(w, r, headers)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(wire.ReplyLimit)
	cipher, _ := wire.NewAESCrypto(secret)
	read := func(v any) error {
		conn.SetReadDeadline(time.Now().Add(15 * time.Second))
		kind, b, err := conn.ReadMessage()
		if err != nil || kind != websocket.TextMessage {
			return wire.ErrInvalid
		}
		return wire.Unseal(cipher, b, wire.ReplyLimit, v)
	}
	var hello wire.Hello
	if read(&hello) != nil || hello.Validate(s) != nil {
		return
	}
	if batch != "" {
		survey, e := wire.ReceiveSurvey(hello, batch, read)
		if e != nil {
			return
		}
		hello.Startup.Survey = survey
	}
	a, err := h.hooks.Admit(r.Context(), ident, hello)
	if err != nil {
		return
	}
	a.Batch = batch
	a.Session = s
	a.Major = wire.Major
	a.Challenge = hello.Challenge
	a.ServerTime = time.Now().UnixMilli()
	if a.Validate(hello) != nil {
		return
	}
	b, err := wire.Encode(cipher, a, wire.CommandLimit)
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err != nil || conn.WriteMessage(websocket.TextMessage, b) != nil {
		return
	}
	var ready wire.Ready
	if read(&ready) != nil || ready.Session != s || ready.Major != wire.Major || ready.Challenge != hello.Challenge || ready.Active != a.Active || ready.History != a.History {
		return
	}
	again, _, err := h.auth(r)
	if err != nil || again != ident {
		return
	}
	if a.Active && a.Scope != nil && (ready.InstanceID == "" || hello.Startup.InstanceID != "" && hello.Startup.InstanceID != ready.InstanceID) {
		return
	}
	if a.Active && a.History && h.hooks.History != nil {
		site := wire.Site{NodeID: ident.ID, InstallationID: a.InstallationID, InstanceID: ready.InstanceID}
		if ready.Progress == nil || h.hooks.History(r.Context(), site, *ready.Progress) != nil {
			return
		}
	}
	info := Info{Instance: ready.InstanceID, Session: s, Hello: hello, Active: a.Active, Connected: time.Now()}
	p := newPeer(conn, info, ident.Generation, serial, cipher)
	p.gate = a.Scope
	h.mu.Lock()
	old := h.peers[ident.ID]
	if h.closed || old != nil && (old.serial > serial || old.info.Active && !a.Active) {
		h.mu.Unlock()
		p.stop()
		return
	}
	h.peers[ident.ID] = p
	h.mu.Unlock()
	defer h.remove(p)
	if old != nil {
		old.stop()
	}
	// A node awaiting operator approval sends only pong frames. Control
	// frames never return from ReadMessage. Keep the reviewed session
	// alive without granting it a scope or treating it as an active node.
	const peerTimeout = 45 * time.Second
	if !info.Active && batch != "" && hello.Startup.Survey.Problem == "" && hello.Startup.Pending == 0 {
		conn.SetPongHandler(func(string) error {
			if current, waiting := h.hooks.Survey(ident.ID); waiting && current == batch {
				return conn.SetReadDeadline(time.Now().Add(peerTimeout))
			}
			return nil
		})
	}
	go p.write()
	if h.hooks.Changed != nil {
		go h.hooks.Changed(info, true)
	}
	go h.events(p)
	for {
		conn.SetReadDeadline(time.Now().Add(peerTimeout))
		kind, b, err := conn.ReadMessage()
		if err != nil || kind != websocket.TextMessage || h.get(ident.ID) != p {
			return
		}
		body, err := wire.Open(cipher, b, wire.ReplyLimit)
		if err != nil {
			return
		}
		var header struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(body, &header) != nil {
			return
		}
		if header.Type == "event" {
			var event wire.Report
			if json.Unmarshal(body, &event) != nil || event.Validate(s.ID, "event") != nil || !p.onceID(event.ID) {
				continue
			}
			select {
			case p.events <- event:
			default:
			}
			continue
		}
		reply, err := wire.ReadResponse(body, s.ID)
		if err == nil {
			p.finish(reply)
		}
	}
}

func (h *Hub) events(p *peer) {
	for {
		select {
		case <-p.done:
			return
		case ev := <-p.events:
			if h.get(p.info.NodeID) != p {
				return
			}
			if h.hooks.Event != nil {
				h.hooks.Event(p.info, ev)
			}
		}
	}
}

var ErrOffline = errors.New("PRE_SEND_OFFLINE")
var ErrUnknown = errors.New("IN_FLIGHT_DISCONNECT")
