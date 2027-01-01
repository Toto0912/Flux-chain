package socket

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/authority"
	"github.com/go-gost/x/internal/util/nftforward"
	"github.com/go-gost/x/internal/util/panelurl"
	"github.com/go-gost/x/service"
	"github.com/gorilla/websocket"
)

func StartWebSocketReporterWithConfig(addr, secret, version string, services []string, activate func(wire.Admission) error) *WebSocketReporter {
	w := NewWebSocketReporter(addr, secret)
	w.addr = addr
	w.secret = secret
	w.version = version
	w.storedServices = services
	w.activate = activate
	w.Start()
	return w
}

func (w *WebSocketReporter) connect() (*websocket.Conn, error) {
	protocolUpdateMu.Lock()
	cfg, _, err := w.readProtocolConfig()
	protocolUpdateMu.Unlock()
	if err != nil {
		return nil, err
	}
	ep, err := panelurl.Parse(w.addr)
	if err != nil {
		return nil, fmt.Errorf("无效的面板地址")
	}
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = 10 * time.Second
	headers := make(http.Header)
	headers.Set(wire.SecretHeader, w.secret)
	headers.Set(wire.ProtocolHeader, wire.Version)
	conn, resp, err := dialer.DialContext(w.ctx, ep.WebSocketURL(wire.Socket, ""), headers)
	if err != nil {
		if resp != nil {
			resp.Body.Close()
			return nil, fmt.Errorf("v2 面板握手失败 HTTP %d，请检查版本和代理", resp.StatusCode)
		}
		return nil, fmt.Errorf("连接面板失败 %s", panelurl.SanitizeError(err, w.secret))
	}
	// Until registration, Stop has no socket to close via w.conn. Hand off
	// cancellation under connMutex only once the session has been accepted.
	stopHandshake := context.AfterFunc(w.ctx, func() { _ = conn.Close() })
	defer stopHandshake()
	accepted := false
	defer func() {
		if !accepted {
			conn.Close()
		}
	}()
	s, err := wire.ReadSession(resp.Header)
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(wire.CommandLimit)
	inv := nftforward.StartupInventory()
	inv.Services = w.storedServices
	hello := wire.Hello{Session: s, Major: wire.Major, Challenge: wire.ID(), Agent: w.version, HTTP: cfg.Http, TLS: cfg.Tls, Socks: cfg.Socks, Features: wire.Features(), Startup: inv}
	started := time.Now()
	if err = sendHandshake(conn, w, hello); err != nil {
		return nil, err
	}
	batch := wire.Single(resp.Header, wire.BatchHeader)
	if batch != "" {
		if !wire.ValidBatch(batch) {
			return nil, wire.ErrInvalid
		}
		ctx, cancel := context.WithTimeout(w.ctx, 10*time.Second)
		survey := nftforward.ReadSurvey(ctx, inv, s.NodeID)
		cancel()
		if err := wire.SendSurvey(hello, batch, &survey, func(p any) error { return sendHandshake(conn, w, p) }); err != nil {
			return nil, err
		}
	}
	conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	kind, b, err := conn.ReadMessage()
	received := time.Now()
	var admission wire.Admission
	if err != nil || kind != websocket.TextMessage || wire.Unseal(w.aesCrypto, b, wire.CommandLimit, &admission) != nil || admission.Validate(hello) != nil || admission.Batch != batch {
		return nil, wire.ErrInvalid
	}
	if w.ctx.Err() != nil {
		return nil, context.Canceled
	}
	if admission.Active {
		if !admission.History || admission.Scope == nil || admission.InstallationID == "" {
			return nil, wire.ErrRestricted
		}
		if inv.State == "unverified" {
			return nil, errors.New("节点本地身份待核实")
		}
		if w.activate != nil {
			if err = w.activate(admission); err != nil {
				return nil, err
			}
		}
		nftforward.DefaultCoordinator().ResetSession(s.NodeID, s.ID)
		nftforward.DefaultCoordinator().SetDNSInitial(s.ID, s.DNS)
	}
	ready := wire.Ready{Session: s, Major: wire.Major, Challenge: hello.Challenge, Active: admission.Active, History: admission.History}
	if admission.Active {
		_, ready.InstanceID, _ = nftforward.DefaultCoordinator().Inventory()
		site := wire.Site{NodeID: s.NodeID, InstanceID: ready.InstanceID, InstallationID: admission.InstallationID}
		report := wire.ReclaimReceipt{Site: site, Result: "PROGRESS"}
		if w.control != nil {
			report = w.control.Progress()
		} else {
			report, err = authority.StartupProgress(".", site)
			if err != nil {
				return nil, fmt.Errorf("读取节点授权进度: %w", err)
			}
		}
		ready.Progress = &report
	}
	if err = sendHandshake(conn, w, ready); err != nil {
		return nil, err
	}
	w.connMutex.Lock()
	defer w.connMutex.Unlock()
	if w.ctx.Err() != nil {
		return nil, w.ctx.Err()
	}
	if admission.Scope != nil {
		if err = w.openControl(s, admission.InstallationID); err != nil {
			return nil, err
		}
	}
	if admission.Active && w.control != nil {
		w.control.Calibrate(admission.ServerTime, started, received)
		if admission.Policy != nil {
			if err = w.control.ApplyPolicy(s.ID, *admission.Policy); err != nil {
				return nil, err
			}
		}
		if err = w.control.ReconnectFloor(s.ID, admission.DeniedThrough); err != nil {
			return nil, err
		}
	}
	w.protocolSession = s.ID
	w.checkingTransfer = batch != ""
	w.seenControl = make(map[string]int64)
	w.conn = conn
	w.connected = true
	w.active = admission.Active
	if admission.Active {
		service.SetReportSession(s.ID)
		if w.onConnected != nil {
			w.onConnected()
		}
	}
	accepted = true
	return conn, nil
}
func sendHandshake(c *websocket.Conn, w *WebSocketReporter, v any) error {
	data, err := wire.Encode(w.aesCrypto, v, wire.ReplyLimit)
	if err != nil {
		return err
	}
	c.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return c.WriteMessage(websocket.TextMessage, data)
}
func (w *WebSocketReporter) receiveMessages(conn *websocket.Conn, active bool) {
	reset := func() error { return conn.SetReadDeadline(time.Now().Add(35 * time.Second)) }
	conn.SetPingHandler(func(s string) error {
		if err := reset(); err != nil {
			return err
		}
		return conn.WriteControl(websocket.PongMessage, []byte(s), time.Now().Add(time.Second*3))
	})
	for w.ctx.Err() == nil {
		reset()
		t, data, err := conn.ReadMessage()
		if err != nil || t != websocket.TextMessage || !active {
			return
		}
		body, err := wire.Open(w.aesCrypto, data, wire.CommandLimit)
		if err != nil {
			return
		}
		cmd, err := wire.DecodeCommand(body)
		if err != nil {
			return
		}
		if cmd.Validate(cmd.ControlSession, wire.Features()) != nil || !w.acceptControl(cmd) {
			continue
		}
		w.dispatchCommand(cmd)
	}
}
