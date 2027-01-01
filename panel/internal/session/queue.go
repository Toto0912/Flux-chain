package session

import (
	"context"
	"errors"
	"sync"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/gorilla/websocket"
)

type waiter struct {
	want  string
	reply chan wire.CommandResponse
}
type delivery struct {
	kind, key, id string
	revision      int64
	ctx           context.Context
	frame         []byte
}
type peer struct {
	opening    sync.Mutex
	sentRev    int64
	gate       *wire.AdmissionScope
	conn       *websocket.Conn
	info       Info
	serial     uint64
	generation string
	cipher     *wire.AESCrypto
	pending    map[string]waiter
	seen       map[string]time.Time
	cleanAt    int
	mu         sync.Mutex
	once       sync.Once
	queue      [3]chan delivery
	events     chan wire.Report
	done       chan struct{}
}

func newPeer(c *websocket.Conn, i Info, gen string, serial uint64, cipher *wire.AESCrypto) *peer {
	return &peer{conn: c, info: i, serial: serial, generation: gen, cipher: cipher, done: make(chan struct{}),
		pending: make(map[string]waiter), seen: make(map[string]time.Time), cleanAt: 1024,
		events: make(chan wire.Report, 64), queue: [3]chan delivery{make(chan delivery, 32), make(chan delivery, 64), make(chan delivery, 16)}}
}
func (p *peer) stop() { p.once.Do(func() { close(p.done); p.conn.Close() }) }
func (p *peer) write() {
	defer p.stop()
	heartbeat := time.NewTicker(10 * time.Second)
	defer heartbeat.Stop()
	for {
		var d delivery
		select {
		case <-p.done:
			return
		case d = <-p.queue[wire.Urgent]:
		default:
			select {
			case <-p.done:
				return
			case <-heartbeat.C:
				if p.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(3*time.Second)) != nil {
					return
				}
				continue
			case d = <-p.queue[wire.Urgent]:
			case d = <-p.queue[wire.Control]:
			case d = <-p.queue[wire.Probe]:
			}
		}
		if !p.allowed(d.kind, d.key, d.revision) {
			p.finish(wire.CommandResponse{Type: wire.ResponseType(d.kind), RequestId: d.id, ControlSession: p.info.ID, ErrorKind: "RECONCILING", Message: "scope no longer ready"})
			continue
		}
		if d.ctx.Err() != nil {
			continue
		}
		deadline := time.Now().Add(5 * time.Second)
		if t, ok := d.ctx.Deadline(); ok && t.Before(deadline) {
			deadline = t
		}
		p.conn.SetWriteDeadline(deadline)
		if p.conn.WriteMessage(websocket.TextMessage, d.frame) != nil {
			return
		}
	}
}
func (p *peer) finish(reply wire.CommandResponse) {
	p.mu.Lock()
	defer p.mu.Unlock()
	w, ok := p.pending[reply.RequestId]
	if !ok || reply.Type != w.want {
		return
	}
	delete(p.pending, reply.RequestId)
	w.reply <- reply
}
func (h *Hub) Call(ctx context.Context, id int64, session, kind string, in, out any) error {
	ctx, cancel := context.WithTimeout(ctx, CommandBudget(kind))
	defer cancel()
	p := h.get(id)
	if p == nil {
		return ErrOffline
	}
	if !p.info.Active {
		return errors.New("PRE_SEND_BLOCKED")
	}
	if session != "" && p.info.ID != session {
		return errors.New("PRE_SEND_SESSION_MISMATCH")
	}
	op, ok := wire.Lookup(kind)
	if !ok || !op.Supported(p.info.Hello.Features) {
		return errors.New("PRE_SEND_UNSUPPORTED")
	}
	for attempt := 0; ; attempt++ {
		r, err := p.call(ctx, op, in)
		if err != nil {
			return err
		}
		if h.get(id) != p {
			return ErrUnknown
		}
		if !r.Success && r.ErrorKind == "BUSY" && r.Data == nil && attempt == 0 && op.Lane == wire.NftChangeLane {
			select {
			case <-ctx.Done():
				return errors.New("PRE_SEND_DEADLINE")
			case <-time.After(200 * time.Millisecond):
			}
			if h.get(id) != p {
				return errors.New("PRE_SEND_SESSION_MISMATCH")
			}
			continue
		}
		if r.Success && kind == "SyncAuthority" {
			var request wire.SyncAuthority
			var reply wire.AuthorityReceipt
			if wire.Convert(in, &request) != nil || wire.Convert(r.Data, &reply) != nil || reply.Site != request.Site || reply.BatchID != request.Page.BatchID || reply.SyncRev != request.Page.SyncRev || reply.Complete != request.Page.Complete {
				return ErrUnknown
			}
			if request.Gate != nil && reply.Complete {
				if err = p.advance(*request.Gate); err != nil {
					return err
				}
			}
		}
		if out != nil && r.Data != nil {
			if wire.Convert(r.Data, out) != nil {
				return ErrUnknown
			}
		}
		if !r.Success {
			return &wire.RemoteError{Kind: r.ErrorKind, Message: r.Message}
		}
		return nil
	}
}
func (p *peer) call(ctx context.Context, op wire.Operation, in any) (wire.CommandResponse, error) {
	var empty wire.CommandResponse
	key, _ := ctx.Value(scopeKey{}).(string)
	p.mu.Lock()
	var rev int64
	if p.gate != nil {
		rev = p.gate.Revision
	}
	p.mu.Unlock()
	if !p.allowed(op.Name, key, rev) {
		return empty, wire.ErrRestricted
	}
	req := wire.CommandMessage{ScopeKey: key, GateRev: rev, WireMajor: wire.Major, RequestId: wire.ID(), Type: op.Name, ControlSession: p.info.ID, IssuedAt: time.Now().UnixMilli(), Data: in}
	if err := req.Validate(p.info.ID, p.info.Hello.Features); err != nil {
		return empty, errors.New("PRE_SEND_ERROR: invalid command")
	}
	b, err := wire.Encode(p.cipher, req, wire.CommandLimit)
	if err != nil {
		return empty, errors.New("PRE_SEND_ERROR: cannot encode command")
	}
	if ctx.Err() != nil {
		return empty, errors.New("PRE_SEND_DEADLINE")
	}
	w := waiter{wire.ResponseType(op.Name), make(chan wire.CommandResponse, 1)}
	p.mu.Lock()
	p.pending[req.RequestId] = w
	p.mu.Unlock()
	defer func() { p.mu.Lock(); delete(p.pending, req.RequestId); p.mu.Unlock() }()
	select {
	case <-ctx.Done():
		return empty, errors.New("PRE_SEND_DEADLINE")
	case <-p.done:
		return empty, ErrOffline
	case p.queue[op.Priority] <- delivery{ctx: ctx, frame: b, key: key, kind: op.Name, id: req.RequestId, revision: rev}:
	default:
		return empty, errors.New("PRE_SEND_BUSY")
	}
	select {
	case <-p.done:
		return empty, ErrUnknown
	case <-ctx.Done():
		return empty, errors.Join(ErrUnknown, ctx.Err())
	case r := <-w.reply:
		return r, nil
	}
}

type scopeKey struct{}

func WithScope(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, scopeKey{}, key)
}
func (p *peer) allowed(kind, key string, rev int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.gate == nil || p.gate.CanSend(kind, key, rev, p.info.Hello.Features)
}
func (p *peer) advance(g wire.AdmissionScope) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.gate != nil {
		if err := p.gate.Next(g); err != nil {
			return err
		}
	}
	p.gate = &g
	return nil
}

// CommandBudget caps both queued and running work. WithTimeout always
// respects a caller's earlier deadline.
func CommandBudget(kind string) time.Duration {
	if kind == "TcpPing" {
		return 21 * time.Second
	}
	return 10 * time.Second
}
