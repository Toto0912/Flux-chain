package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-gost/core/logger"
	"github.com/go-gost/x/api"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/loader"
	"github.com/go-gost/x/config/parsing/parser"
	xlogger "github.com/go-gost/x/logger"
	"github.com/go-gost/x/registry"
)

// Full reload changes process-wide registries. Each case runs with its own
// registry, configuration file and working directory.
func TestConfigurationReload(t *testing.T) {
	cases := map[string]func(*testing.T, *reloadAPI){
		"files":            checkRecorderChanges,
		"listeners":        checkListenerRecovery,
		"limiter":          checkLimiterReload,
		"dependencies":     checkReloadInputs,
		"udp":              checkUDPReload,
		"staged-logs":      checkStagedLogPolicy,
		"rotated-to-plain": checkPlainSwitch,
		"same-number":      checkIndependentSockets,
	}
	if name := os.Getenv("FC_CONFIG_RELOAD_CHILD"); cases[name] != nil {
		dir, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		if err = os.Chdir(t.TempDir()); err != nil {
			t.Fatal(err)
		}
		defer os.Chdir(dir)
		t.Setenv("GOST_LOGGER_LEVEL", "")
		logger.SetDefault(xlogger.NewLogger())
		gin.SetMode(gin.TestMode)
		router := gin.New()
		api.Register(router, nil)
		parser.Init(parser.Args{CfgFile: "node.json"})
		cases[name](t, &reloadAPI{t: t, router: router})
		return
	}
	for name := range cases {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestConfigurationReload$")
			cmd.Env = append(os.Environ(), "FC_CONFIG_RELOAD_CHILD="+name)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
		})
	}
}

type reloadAPI struct {
	t      *testing.T
	router http.Handler
}

func (a *reloadAPI) call(method, path, body string, want int) string {
	a.t.Helper()
	req := httptest.NewRequest(method, "/config"+path, strings.NewReader(body))
	req.SetBasicAuth("fixture", "local")
	req.Header.Set("Content-Type", "application/json")
	out := httptest.NewRecorder()
	a.router.ServeHTTP(out, req)
	if out.Code != want {
		a.t.Fatalf("%s %s returned %d, want %d: %s", method, path, out.Code, want, out.Body.String())
	}
	return out.Body.String()
}

func (a *reloadAPI) reload(cfg *config.Config, want int) string {
	a.t.Helper()
	cfg.API = &config.APIConfig{Addr: "127.0.0.1:0"}
	raw, err := json.Marshal(cfg)
	if err != nil {
		a.t.Fatal(err)
	}
	if err = os.WriteFile("node.json", raw, 0600); err != nil {
		a.t.Fatal(err)
	}
	return a.call("POST", "/reload", "", want)
}

func checkRecorderChanges(t *testing.T, api *reloadAPI) {
	path, err := filepath.Abs("main.log")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		Log:     &config.LogConfig{Output: path, Rotation: &config.LogRotationConfig{MaxSize: 1, MaxBackups: 2}},
		Loggers: []*config.LoggerConfig{{Name: "audit", Log: &config.LogConfig{Output: "./main.log"}}},
	}
	if err := loader.Load(config.Clone(cfg)); err == nil || !strings.Contains(err.Error(), "audit") {
		t.Fatal("expected policy conflict at startup", err)
	}
	cfg.Loggers[0].Log.Rotation = cfg.Log.Rotation
	api.reload(cfg, 200)
	log := registry.LoggerRegistry().Get("audit")
	api.call("POST", "/recorders", `{"name":"bad","file":{"path":"."}}`, 400)
	api.call("POST", "/recorders", `{"name":"bad","file":{"path":"main.log"}}`, 400)
	if registry.RecorderRegistry().IsRegistered("bad") {
		t.Fatal("failed creation left a recorder")
	}
	api.call("POST", "/recorders", `{"name":"events","file":{"path":"events.log","sep":"\n"}}`, 200)
	rec := registry.RecorderRegistry().Get("events")
	record := func(msg string) {
		t.Helper()
		if err := rec.Record(context.Background(), []byte(msg)); err != nil {
			t.Fatal(err)
		}
	}
	record("before")
	api.call("PUT", "/recorders/events", `{"file":{"path":".","rotation":{"maxAge":1}}}`, 400)
	api.call("PUT", "/recorders/events", `{"file":{"path":"main.log","rotation":{"maxSize":1,"maxBackups":5}}}`, 400)
	api.call("PUT", "/recorders/events", `{"file":`, 400)
	record("after")
	api.call("POST", "?format=json&path=saved.json", "", 200)
	saved, err := os.ReadFile("saved.json")
	var disk config.Config
	if err != nil || json.Unmarshal(saved, &disk) != nil || len(disk.Recorders) != 1 || disk.Recorders[0].File.Path != "events.log" {
		t.Fatalf("persisted invalid recorder: %v %s", err, saved)
	}
	if b, err := os.ReadFile("events.log"); err != nil || string(b) != "before\nafter\n" {
		t.Fatalf("lost recorder output: %v %q", err, b)
	}
	api.call("PUT", "/recorders/events", `{"file":{"path":"main.log","rotation":{"maxSize":1,"maxBackups":2}}}`, 200)
	record("shared")
	cfg = config.Global()
	cfg.Log.Rotation.MaxBackups = 5
	api.reload(cfg, 400)
	log.Warn("retained")
	record("after-rejection")
	cfg.Loggers[0].Log.Rotation.MaxBackups = 5
	cfg.Recorders[0].File.Rotation.MaxBackups = 5
	api.reload(cfg, 200)
	record("after-switch")
	api.call("DELETE", "/recorders/events", "", 200)
	log.Info("after-delete")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"shared", "retained", "after-rejection", "after-switch", "after-delete"} {
		if bytes.Count(b, []byte(marker)) != 1 {
			t.Fatalf("missing or duplicated %s in %s", marker, b)
		}
	}
}

func checkListenerRecovery(t *testing.T, api *reloadAPI) {
	listen := func(addr string) net.Listener {
		t.Helper()
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		return ln
	}
	const local = "127.0.0.1:0"
	target := listen(local)
	defer target.Close()
	go func() {
		for {
			conn, err := target.Accept()
			if err != nil {
				return
			}
			go func() { defer conn.Close(); _, _ = io.Copy(conn, conn) }()
		}
	}()
	busy := listen(local)
	defer busy.Close()
	active, paused, extra := listen(local), listen(local), listen(local)
	entry, free := active.Addr().String(), extra.Addr().String()
	defer paused.Close()
	active.Close()
	extra.Close()
	service := func(name, addr string) *config.ServiceConfig {
		return &config.ServiceConfig{Name: name, Addr: addr, Listener: &config.ListenerConfig{Type: "tcp"}, Handler: &config.HandlerConfig{Type: "tcp"}, Forwarder: &config.ForwarderConfig{Hop: "route"}}
	}
	cfg := &config.Config{
		Log:      &config.LogConfig{Output: "none"},
		Authers:  []*config.AutherConfig{{Name: "gate", Auths: []*config.AuthConfig{{Username: "user", Password: "original"}}}},
		Hops:     []*config.HopConfig{{Name: "route", Nodes: []*config.NodeConfig{{Name: "echo", Addr: target.Addr().String()}}}},
		Services: []*config.ServiceConfig{service("live", entry), service("paused", paused.Addr().String())},
	}
	cfg.Services[1].Metadata = map[string]any{"paused": true}
	api.reload(cfg, 200)
	dial := func(addr string) net.Conn {
		t.Helper()
		c, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	echo := func(c net.Conn) {
		t.Helper()
		c.SetDeadline(time.Now().Add(2 * time.Second))
		want := []byte("reload-check")
		if _, err := c.Write(want); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(want))
		if _, err := io.ReadFull(c, got); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("echo %q: %v", got, err)
		}
	}
	check := func() {
		t.Helper()
		c := dial(entry)
		defer c.Close()
		echo(c)
		if len(config.Global().Services) != 2 || len(registry.ServiceRegistry().GetAll()) != 1 || registry.ServiceRegistry().IsRegistered("paused") {
			t.Fatal("incorrect active services")
		}
		gate := registry.AutherRegistry().Get("gate")
		if _, ok := gate.Authenticate(context.Background(), "user", "original"); !ok {
			t.Fatal("old credentials not restored")
		}
		if _, ok := gate.Authenticate(context.Background(), "user", "edited"); ok {
			t.Fatal("uncommitted credentials accepted")
		}
	}
	check()
	held := dial(entry)
	defer held.Close()
	echo(held)
	old := registry.ServiceRegistry().Get("live")
	for _, first := range []bool{false, true} {
		bad := config.Clone(cfg)
		bad.Hops[0].Nodes[0].Addr = busy.Addr().String()
		bad.Authers[0].Auths[0].Password = "edited"
		conflict := service("busy", busy.Addr().String())
		if first {
			bad.Services = append([]*config.ServiceConfig{conflict}, bad.Services...)
		} else {
			bad.Services = append(bad.Services, conflict)
		}
		api.reload(bad, 400)
		if registry.ServiceRegistry().Get("live") != old {
			t.Fatal("replaced an unrelated healthy listener")
		}
		echo(held)
		check()
	}
	// The first new socket can bind. The next takes over the original port
	// but fails during handler initialization, after the old listener closed.
	late := config.Clone(cfg)
	late.Services = append(late.Services, service("extra", free))
	late.Services[0].Handler.Type = "missing-handler"
	late.Hops[0].Nodes[0].Addr = busy.Addr().String()
	late.Authers[0].Auths[0].Password = "edited"
	msg := api.reload(late, 400)
	if !strings.Contains(msg, "missing-handler") {
		t.Fatal(msg)
	}
	check()
	echo(held)
	listen(free).Close()
	cfg.Services = append(cfg.Services, service("extra", free))
	cfg.Authers[0].Auths[0].Password = "edited"
	api.reload(cfg, 200)
	if _, ok := registry.AutherRegistry().Get("gate").Authenticate(context.Background(), "user", "edited"); !ok {
		t.Fatal("replacement not applied")
	}
	for _, addr := range []string{entry, free} {
		c := dial(addr)
		echo(c)
		c.Close()
	}
	api.reload(&config.Config{Log: &config.LogConfig{Output: "none"}}, 200)
}

// A new named logger must not rotate the live file during listener setup.
// The candidate's limit is smaller than the current file.
func checkStagedLogPolicy(t *testing.T, api *reloadAPI) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	cfg := &config.Config{Log: &config.LogConfig{Output: "current.log", Rotation: &config.LogRotationConfig{MaxSize: 2, MaxBackups: 2}}}
	api.reload(cfg, 200)
	logger.Default().Info(strings.Repeat("a", (1<<20)+64))
	cfg.Log.Rotation.MaxSize = 1
	cfg.Loggers = []*config.LoggerConfig{{Name: "added", Log: cfg.Log}}
	cfg.Services = []*config.ServiceConfig{{Name: "extra", Addr: busy.Addr().String(), Logger: "added"}}
	api.reload(cfg, 400)
	logger.Default().Info("still-here")
	current, err := os.ReadFile("current.log")
	if err != nil || len(current) < (1<<20) || !bytes.Contains(current, []byte("still-here")) {
		t.Fatalf("rejected policy affected live file: size=%d err=%v", len(current), err)
	}
	api.reload(&config.Config{Log: &config.LogConfig{Output: "none"}}, 200)
}

// Independent TCP and UDP sockets often use the same port number.
func checkIndependentSockets(t *testing.T, api *reloadAPI) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	addr := busy.Addr().String()
	current := &config.ServiceConfig{Name: "datagrams", Addr: addr, Listener: &config.ListenerConfig{Type: "udp"}, Handler: &config.HandlerConfig{Type: "udp"}}
	cfg := &config.Config{Log: &config.LogConfig{Output: "none"}, Services: []*config.ServiceConfig{current}}
	api.reload(cfg, 200)
	old := registry.ServiceRegistry().Get(current.Name)
	cfg.Services = append(cfg.Services, &config.ServiceConfig{Name: "conflict", Addr: addr})
	api.reload(cfg, 400)
	if old == nil || registry.ServiceRegistry().Get(current.Name) != old {
		t.Fatal("TCP bind failure replaced an independent UDP listener")
	}
	api.reload(&config.Config{Log: &config.LogConfig{Output: "none"}}, 200)
}

// The running logger can rotate the destination between the new plain
// writer's file check and activation, including during listener setup.
func checkPlainSwitch(t *testing.T, api *reloadAPI) {
	cfg := &config.Config{Log: &config.LogConfig{Output: "transition.log", Rotation: &config.LogRotationConfig{MaxSize: 1, MaxBackups: 2}}}
	api.reload(cfg, 200)
	logger.Default().Info(strings.Repeat("x", (1<<20)-150))
	cfg.Log.Rotation = nil
	cfg.Services = []*config.ServiceConfig{{Name: "forward", Addr: "127.0.0.1:0", Handler: &config.HandlerConfig{Type: "tcp"}}}
	api.reload(cfg, 200)
	logger.Default().Info("after-switch")
	current, err := os.ReadFile("transition.log")
	if err != nil || !bytes.Contains(current, []byte("after-switch")) {
		t.Fatalf("new plain logger is writing to the archive: size=%d err=%v", len(current), err)
	}
	api.reload(&config.Config{Log: &config.LogConfig{Output: "none"}}, 200)
}

// A broken stored rule must not stop independent services at startup. Once
// running, a reload must not silently drop the rule or its limiter.
func checkLimiterReload(t *testing.T, api *reloadAPI) {
	const managed, paused = "12_7_2_tcp", "13_7_2_tcp"
	cfg := &config.Config{
		Log: &config.LogConfig{Output: "none"},
		Services: []*config.ServiceConfig{
			{Name: managed, Addr: "127.0.0.1:0", Limiter: "42"},
			{Name: paused, Addr: "127.0.0.1:0", Limiter: "absent", Metadata: map[string]any{"paused": true}},
			{Name: "independent", Addr: "127.0.0.1:0"},
		},
	}
	cfg.API = &config.APIConfig{Addr: "127.0.0.1:0"}
	config.Set(cfg)
	if err := loader.Load(config.Clone(cfg)); err != nil {
		t.Fatal(err)
	}
	services := registry.ServiceRegistry()
	if services.Get(managed) != nil || services.Get(paused) != nil || services.Get("independent") == nil {
		t.Fatal("startup isolation failed")
	}
	go services.Get("independent").Serve()
	// An unchanged file after startup still needs the missing definition.
	api.reload(cfg, 400)
	cfg.Limiters = []*config.LimiterConfig{{Name: "42", Limits: []string{"$ 1MB 1MB"}}}
	api.reload(cfg, 200)
	live, other := services.Get(managed), services.Get("independent")
	limits := registry.TrafficLimiterRegistry()
	limit := limits.GetAll()["42"]
	if live == nil || other == nil || services.Get(paused) != nil || limit == nil {
		t.Fatal("invalid listener or limiter state after repair")
	}
	bad := config.Clone(cfg)
	bad.Limiters[0].Name = "43"
	msg := api.reload(bad, 400)
	if !strings.Contains(msg, managed) || !strings.Contains(msg, "42") {
		t.Fatal("missing service name or limiter ID", msg)
	}
	if services.Get(managed) != live || services.Get("independent") != other || services.Get(paused) != nil {
		t.Fatal("rejected config affected live listeners")
	}
	saved := config.Global()
	if ref, ok := registry.ForwardReference(managed); !ok || ref != "42" || limits.GetAll()["42"] != limit || limits.IsRegistered("43") ||
		saved.Services[0].Limiter != "42" || len(saved.Limiters) != 1 || saved.Limiters[0].Name != "42" {
		t.Fatal("rejected config affected the limiter")
	}
	bad.Services[0].Limiter = "43"
	api.reload(bad, 200)
	if ref, ok := registry.ForwardReference(managed); !ok || ref != "43" || !limits.IsRegistered("43") || limits.IsRegistered("42") || services.Get(paused) != nil {
		t.Fatal("valid replacement not applied")
	}
	api.reload(&config.Config{Log: cfg.Log}, 200)
}

// A referenced file can change independently of the main config.
func checkReloadInputs(t *testing.T, api *reloadAPI) {
	cfg := &config.Config{Log: &config.LogConfig{Output: "none"}, Authers: []*config.AutherConfig{{Name: "gate", File: &config.FileLoader{Path: "credentials.txt"}}}}
	for _, value := range []string{"before", "after"} {
		if err := os.WriteFile("credentials.txt", []byte("member "+value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		api.reload(cfg, 200)
		gate := registry.AutherRegistry().Get("gate")
		if _, ok := gate.Authenticate(context.Background(), "member", value); !ok {
			t.Fatal("stale authentication file after reload", value)
		}
	}
	api.reload(&config.Config{Log: cfg.Log}, 200)
}

// Send a server-initiated packet before the client can create a new mapping.
// A successful request/reply after a reload alone would mask a lost session.
func checkUDPReload(t *testing.T, api *reloadAPI) {
	listen := func() net.PacketConn {
		t.Helper()
		s, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	target, replacement := listen(), listen()
	reservation := listen()
	addr := reservation.LocalAddr().String()
	reservation.Close()
	const name = "12_7_2_udp"
	svc := &config.ServiceConfig{
		Name: name, Addr: addr, Limiter: "42",
		Listener:  &config.ListenerConfig{Type: "udp", Metadata: map[string]any{"keepAlive": true, "ttl": "60s"}},
		Handler:   &config.HandlerConfig{Type: "udp"},
		Forwarder: &config.ForwarderConfig{Nodes: []*config.ForwardNodeConfig{{Name: "game", Addr: target.LocalAddr().String()}}},
	}
	cfg := &config.Config{
		Services: []*config.ServiceConfig{svc},
		Limiters: []*config.LimiterConfig{{Name: "42", Limits: []string{"$ 1MB 1MB"}}},
		Log:      &config.LogConfig{Output: "game.log", Rotation: &config.LogRotationConfig{MaxSize: 1, MaxBackups: 3}},
	}
	api.reload(cfg, 200)
	services := registry.ServiceRegistry()
	live := services.Get(name)
	limiter := registry.TrafficLimiterRegistry().GetAll()["42"]
	client, err := net.Dial("udp4", live.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	send := func(dst net.PacketConn, msg string) net.Addr {
		t.Helper()
		if _, err := client.Write([]byte(msg)); err != nil {
			t.Fatal(err)
		}
		dst.SetReadDeadline(time.Now().Add(2 * time.Second))
		var buf [64]byte
		n, peer, err := dst.ReadFrom(buf[:])
		if err != nil || string(buf[:n]) != msg {
			t.Fatalf("receiving %q: %v", msg, err)
		}
		return peer
	}
	original := send(target, "start")
	check := func(msg string) {
		t.Helper()
		if live != services.Get(name) || limiter != registry.TrafficLimiterRegistry().GetAll()["42"] {
			t.Fatal(msg, "live service or limiter replaced")
		}
		if _, err := target.WriteTo([]byte(msg), original); err != nil {
			t.Fatal(err)
		}
		client.SetReadDeadline(time.Now().Add(2 * time.Second))
		var buf [64]byte
		n, err := client.Read(buf[:])
		if err != nil || string(buf[:n]) != msg {
			t.Fatalf("lost original session %q: %v", msg, err)
		}
		if peer := send(target, "next-"+msg); peer.String() != original.String() {
			t.Fatal(msg, "changed peer", original, peer)
		}
	}
	cfg.Log.Rotation.MaxBackups = 5
	api.reload(cfg, 200)
	if config.Global().Log.Rotation.MaxBackups != 5 {
		t.Fatal("rotation setting not applied")
	}
	check("retention")
	api.reload(cfg, 200)
	check("unchanged")
	bad := config.Clone(cfg)
	bad.Log.Output = "."
	api.reload(bad, 400)
	check("rejected")
	// A real target edit must rebuild the listener and route to the new peer.
	svc.Forwarder.Nodes[0].Addr = replacement.LocalAddr().String()
	api.reload(cfg, 200)
	send(replacement, "moved")
	svc.Metadata = map[string]any{"paused": true}
	api.reload(cfg, 200)
	if services.IsRegistered(name) {
		t.Fatal("pause ignored")
	}
	api.reload(&config.Config{Log: &config.LogConfig{Output: "none"}}, 200)
}
