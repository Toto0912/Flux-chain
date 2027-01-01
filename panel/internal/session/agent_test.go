//go:build agent

package session

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/gorilla/websocket"
)

func launchAgent(t *testing.T, addr, service string) (string, string) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	local := ln.Addr().String()
	ln.Close()
	dir := t.TempDir()
	cfg := map[string]string{
		"config.json": fmt.Sprintf(`{"addr":%q,"secret":%q,"legacy_query_secret":true}`, addr, testSecret),
		"gost.json":   fmt.Sprintf(`{"services":[{"name":%q,"addr":%q,"listener":{"type":"tcp"},"handler":{"type":"tcp"},"forwarder":{"nodes":[{"name":"dst","addr":"127.0.0.1:9"}]}}]}`, service, local),
	}
	for file, s := range cfg {
		if err = os.WriteFile(filepath.Join(dir, file), []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command(os.Getenv("FC_AGENT"), "-C", "gost.json")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "FLUXCHAIN_LEGACY_QUERY_SECRET=1", "FLUXCHAIN_NFT_STATE="+filepath.Join(dir, "nft-state.json"))
	var logs bytes.Buffer
	cmd.Stdout = &logs
	cmd.Stderr = &logs
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	return dir, local
}

func closed(t *testing.T, dir, addr string) {
	if c, err := net.DialTimeout("tcp", addr, time.Millisecond*200); err == nil {
		c.Close()
		t.Fatal("legacy listener opened")
	}
	if dir != "" {
		if files, _ := os.ReadDir(dir); len(files) != 2 {
			t.Fatalf("maintenance wrote state %+v", files)
		}
	}
}

func TestAgentWrongProxy(t *testing.T) {
	for _, status := range []int{200, 301, 302, 307, 404, 101} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			called := make(chan struct{}, 1)
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != wire.Socket || r.URL.RawQuery != "" || r.Header.Get(wire.SecretHeader) != testSecret {
					t.Error("unexpected fallback")
				}
				select {
				case called <- struct{}{}:
				default:
				}
				if status == 200 {
					fmt.Fprint(w, "<html>")
					return
				}
				if status != http.StatusSwitchingProtocols {
					if status >= 300 && status < 400 {
						w.Header().Set("Location", "/system-info")
					}
					w.WriteHeader(status)
					return
				}
				up := websocket.Upgrader{}
				c, e := up.Upgrade(w, r, nil)
				if e == nil {
					c.Close()
				}
			}))
			defer s.Close()
			dir, addr := launchAgent(t, s.URL, "1_1_1_tcp")
			select {
			case <-called:
			case <-time.After(5 * time.Second):
				t.Fatal("no handshake")
			}
			time.Sleep(200 * time.Millisecond)
			closed(t, dir, addr)
		})
	}
}

func TestAgentTakeover(t *testing.T) {
	for _, mode := range []string{"maintenance", "denied-service", "authorized"} {
		t.Run(mode, func(t *testing.T) {
			service := "1_1_1_tcp"
			if mode == "authorized" {
				service = "local-echo"
			}
			var reports atomic.Int32
			var admin atomic.Bool
			admin.Store(true)
			h := New(Hooks{
				Survey: func(int64) (string, bool) {
					if mode == "maintenance" {
						return "pending-approval", true
					}
					return "", false
				},
				Authenticate: func(_ context.Context, s string) (Identity, error) {
					if s != testSecret {
						return Identity{}, wire.ErrInvalid
					}
					return Identity{22, 300, "key"}, nil
				},
				Admit: func(_ context.Context, _ Identity, q wire.Hello) (wire.Admission, error) {
					if q.Startup.State != "new" || len(q.Startup.Services) != 1 || q.Startup.Services[0] != service {
						return wire.Admission{}, wire.ErrInvalid
					}
					a := wire.Admission{Active: mode != "maintenance"}
					if a.Active {
						if !wire.Has(q.Features, wire.HistoryCapability) {
							return wire.Admission{}, wire.ErrRestricted
						}
						a.History = true
						a.InstallationID = "agent-test"
						a.Scope = &wire.AdmissionScope{State: "RECONCILING", Revision: 1, ModeEpoch: 1}
					}
					return a, nil
				},
				History: func(_ context.Context, site wire.Site, progress wire.ReclaimReceipt) error {
					if site.NodeID != 22 || site.InstallationID != "agent-test" || site.InstanceID == "" ||
						progress.Site != site || progress.Result != "PROGRESS" || progress.Applied != nil || progress.Highest != 0 {
						t.Error("unexpected initial control history")
						return wire.ErrInvalid
					}
					return nil
				},
				Report: func(_ context.Context, i Info, r wire.Report) Result {
					if r.Type == wire.Config {
						var raw map[string]json.RawMessage
						if json.Unmarshal(r.Data, &raw) != nil || raw["nftInventoryComplete"] == nil || raw["nftResources"] == nil {
							t.Error("missing config inventory")
						}
						reports.Add(1)
					}
					return Result{Status: 200, Body: []byte("ok")}
				},
			})
			defer h.Close()
			mon := &Monitor{Hub: h, Authorize: func(_ context.Context, k string) bool { return k == "admin" && admin.Load() }}
			h.hooks.Event = func(i Info, r wire.Report) { mon.Observe(i, r.Data) }
			m := http.NewServeMux()
			h.Register(m)
			m.Handle("/system-info", mon)
			s := httptest.NewUnstartedServer(m)
			addr := os.Getenv("FC_AGENT_PROXY")
			if addr != "" {
				s.Listener.Close()
				var err error
				s.Listener, err = net.Listen("tcp", "127.0.0.1:6365")
				if err != nil {
					t.Fatal(err)
				}
			}
			s.Start()
			defer s.Close()
			if addr == "" {
				addr = s.URL
			}
			dir, endpoint := launchAgent(t, addr, service)
			waitFor(t, func() bool { _, ok := h.Info(22); return ok })
			if mode == "maintenance" {
				// The restricted agent has no periodic business reports. It
				// must remain connected while the operator reviews inventory.
				start, ok := h.Info(22)
				if !ok || start.Active || start.Hello.Startup.Survey == nil {
					t.Fatal("expected a restricted transfer session")
				}
				time.Sleep(48 * time.Second)
				if current, ok := h.Info(22); !ok || current.ID != start.ID || current.Active {
					t.Fatal("idle transfer disconnected or received a premature approval")
				}
				closed(t, dir, endpoint)
				if reports.Load() > 0 {
					t.Fatal("premature write")
				}
				return
			}
			// Connection approval never starts a listener. A scoped control
			// command is required, and it cannot take over a managed forward.
			closed(t, "", endpoint)
			i, _ := h.Info(22)
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			if err := h.OpenKeys(ctx, 22, i.ID, "agent-test", gost.LocalScope); err != nil {
				t.Fatal(err)
			}
			local := WithScope(ctx, gost.LocalScope)
			var ack map[string]string
			err := h.Call(local, 22, i.ID, "ResumeService", gost.ResumeServicesRequest{Services: []string{service}}, &ack)
			if mode == "authorized" {
				if err != nil || ack["status"] != "resumed" {
					t.Fatal("local resume", err, ack)
				}
				c, err := net.DialTimeout("tcp", endpoint, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				c.Close()
			} else {
				if err == nil {
					t.Fatal("accepted managed listener as local")
				}
				closed(t, "", endpoint)
			}
			var got map[string]string
			if err := h.Call(context.Background(), 22, "", "ConfirmPause", map[string]any{"services": []string{service}}, &got); err != nil || got[service] != "stopped" && got[service] != "absent" {
				t.Fatalf("no status %v %v", got, err)
			}
			closed(t, "", endpoint)
			if mode != "authorized" {
				return
			}
			waitFor(t, func() bool { return reports.Load() != 0 })
			for _, path := range []string{"/flow/config", "/flow/upload", "/flow/usage-v2"} {
				res, err := http.Post(addr+path, "application/json", strings.NewReader("{}"))
				if err != nil {
					t.Fatal(err)
				}
				res.Body.Close()
				if res.StatusCode < 400 {
					t.Fatal("old path", path)
				}
			}
			ws, _, err := websocket.DefaultDialer.Dial("ws"+addr[4:]+"/system-info?type=0&ticket="+mon.Issue("admin"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer ws.Close()
			ws.SetReadDeadline(time.Now().Add(6 * time.Second))
			var m1 message
			if ws.ReadJSON(&m1) != nil || m1.ID != "22" || m1.Type != "status" {
				t.Fatal("no monitor status")
			}
			if ws.ReadJSON(&m1) != nil || m1.Type != "info" {
				t.Fatal("no monitor data")
			}
			admin.Store(false)
			if _, _, err := ws.ReadMessage(); err == nil {
				t.Fatal("monitor authority retained")
			}
			if _, ok := h.Info(22); !ok {
				t.Fatal("monitor replaced agent")
			}
		})
	}
}
