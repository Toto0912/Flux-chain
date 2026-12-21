package socket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/go-gost/core/listener"
	"github.com/go-gost/core/logger"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/loader"
	"github.com/go-gost/x/config/servicestate"
	_ "github.com/go-gost/x/connector/http"
	_ "github.com/go-gost/x/dialer/tcp"
	_ "github.com/go-gost/x/handler/forward/local"
	"github.com/go-gost/x/internal/util/nftforward"
	_ "github.com/go-gost/x/listener/tcp"
	_ "github.com/go-gost/x/listener/udp"
	xlogger "github.com/go-gost/x/logger"
	"github.com/go-gost/x/registry"
	xservice "github.com/go-gost/x/service"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

func TestChainExitPinSwitchAndRollbackKeepListener(t *testing.T) {
	if logger.Default() == nil {
		logger.SetDefault(xlogger.NewLogger())
	}
	previous := config.Global()
	config.Set(&config.Config{})
	defer config.Set(previous)
	target := func(label byte) string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				c.Write([]byte{label})
				c.Close()
			}
		}()
		return ln.Addr().String()
	}
	first, second := target('a'), target('b')
	service := config.ServiceConfig{Name: "fcx_pin_test", Addr: "127.0.0.1:0",
		Listener: &config.ListenerConfig{Type: "tcp"}, Handler: &config.HandlerConfig{Type: "tcp"},
		Forwarder: &config.ForwarderConfig{Nodes: []*config.ForwardNodeConfig{
			{Name: "first", Addr: first, Matcher: &config.NodeMatcherConfig{Priority: 1}},
			{Name: "second", Addr: second},
		}},
	}
	if err := servicestate.Change("create", []config.ServiceConfig{service}, nil, false); err != nil {
		t.Fatal(err)
	}
	defer registry.ServiceRegistry().Unregister(service.Name)
	running := registry.ServiceRegistry().Get(service.Name)
	check := func(want byte) {
		t.Helper()
		if running != registry.ServiceRegistry().Get(service.Name) {
			t.Fatal("listener replaced")
		}
		c, err := net.DialTimeout("tcp", running.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(2 * time.Second))
		c.Write([]byte("test"))
		var buf [1]byte
		if _, err := io.ReadFull(c, buf[:]); err != nil || buf[0] != want {
			t.Fatalf("target %q, want %q: %v", buf, want, err)
		}
	}
	check('a')
	next := config.CloneService(&service)
	next.Forwarder.Nodes[0].Matcher, next.Forwarder.Nodes[1].Matcher = nil, &config.NodeMatcherConfig{Priority: 1}
	if err := servicestate.Change("update", []config.ServiceConfig{*next}, nil, false); err != nil {
		t.Fatal(err)
	}
	check('b')
	// Force a persistence error after the live pin was changed.
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(dir)
	if err := os.Mkdir("gost.json", 0700); err != nil {
		t.Fatal(err)
	}
	if err := servicestate.Change("update", []config.ServiceConfig{service}, nil, true); err == nil {
		t.Fatal("expected save failure")
	}
	check('b')
}

func TestPauseReloadResumeAndRollback(t *testing.T) {
	if logger.Default() == nil {
		logger.SetDefault(xlogger.NewLogger())
	}
	old, _ := os.Getwd()
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	config.Set(&config.Config{})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	names := []string{"910_1_0_tcp", "910_1_0_udp"}
	var services []config.ServiceConfig
	for i, proto := range []string{"tcp", "udp"} {
		services = append(services, config.ServiceConfig{Name: names[i], Addr: addr, Handler: &config.HandlerConfig{Type: proto}, Listener: &config.ListenerConfig{Type: proto}})
		defer registry.ServiceRegistry().Unregister(names[i])
	}
	if err = createServices(createServicesRequest{Data: services}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = pauseServices(pauseServicesRequest{Services: names}); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile("gost.json")
	if err != nil {
		t.Fatal(err)
	}
	var saved config.Config
	if err = json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	if err = loader.Load(&saved); err != nil {
		t.Fatal(err)
	}
	tcp, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal("paused TCP listener", err)
	}
	tcp.Close()
	udp, err := net.ListenPacket("udp", addr)
	if err != nil {
		t.Fatal("paused UDP listener", err)
	}
	udp.Close()
	reporter := &WebSocketReporter{}
	if _, err = reporter.handleResumeService(map[string]any{"services": names, "limiter": "42"}); !errors.Is(err, servicestate.ErrLimiterMissing) {
		t.Fatalf("missing limiter resumed paused services: %v", err)
	}
	for _, name := range names {
		if registry.ServiceRegistry().Get(name) != nil {
			t.Fatal("missing limiter opened a listener")
		}
	}
	if err = createLimiter(createLimiterRequest{Data: config.LimiterConfig{Name: "42", Limits: []string{"$ 1MB 1MB"}}}); err != nil {
		t.Fatal(err)
	}
	defer registry.TrafficLimiterRegistry().Unregister("42")
	reply, err := reporter.handleResumeService(map[string]any{"services": names, "limiter": "42"})
	if err != nil || reply["limiter"] != "42" {
		t.Fatalf("resume with saved limiter: %v, %v", reply, err)
	}
	for _, svc := range config.Global().Services {
		if svc.Limiter != "42" || svc.Metadata["paused"] == true {
			t.Fatalf("resumed service has wrong limiter or state: %+v", svc)
		}
	}
	if err = resumeServices(resumeServicesRequest{Services: names}); err != nil {
		t.Fatal(err)
	}
	if _, err = reporter.handleResumeService(map[string]any{"services": names, "limiter": ""}); err != nil {
		t.Fatal(err)
	}
	for _, svc := range config.Global().Services {
		if svc.Limiter != "" {
			t.Fatalf("explicit empty limiter retained %q", svc.Limiter)
		}
	}
	if ln, err := net.Listen("tcp", addr); err == nil {
		ln.Close()
		t.Fatal("missing TCP listener")
	}
	if ln, err := net.ListenPacket("udp", addr); err == nil {
		ln.Close()
		t.Fatal("missing UDP listener")
	}
	broken := append([]config.ServiceConfig(nil), services...)
	broken[1].Handler = &config.HandlerConfig{Type: "unknown-fixture"}
	if err = updateServices(updateServicesRequest{Data: broken}); err == nil {
		t.Fatal("expected rollback")
	}
	if ln, err := net.ListenPacket("udp", addr); err == nil {
		ln.Close()
		t.Fatal("lost UDP service after rollback")
	}
	if err = pauseServices(pauseServicesRequest{Services: names}); err != nil {
		t.Fatal(err)
	}
	if err = deleteServices(deleteServicesRequest{Services: names}); err != nil {
		t.Fatal(err)
	}
	if len(config.Global().Services) != 0 {
		t.Fatal("paused configurations still present")
	}
}

func TestProtocolBusyKeepsControlLaneOpen(t *testing.T) {
	ctx := context.Background()
	w := &WebSocketReporter{nftChanges: &changeDispatcher{ctx: ctx, wait: time.Second}, nftControl: newBoundedProbeDispatcher(ctx, 1)}
	exit := make(chan struct{})
	defer close(exit)
	if !w.nftChanges.trySubmit(func() { <-exit }, func() {}) {
		t.Fatal("setup")
	}
	w.dispatchCommand(CommandMessage{Type: "SetProtocol", ControlSession: "previous"})
	done := make(chan struct{})
	if !w.nftControl.trySubmit(func() { close(done) }) {
		t.Fatal("control blocked")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("control starved")
	}
}

func TestChangesKeepOrderAndExpireWithoutExecuting(t *testing.T) {
	for _, expire := range []bool{false, true} {
		d := &changeDispatcher{ctx: context.Background(), wait: time.Second}
		if expire {
			d.wait = 25 * time.Millisecond
		}
		release := make(chan struct{})
		result := make(chan int, 10)
		if !d.trySubmit(func() { <-release }, func() { result <- -1 }) {
			t.Fatal("first submission")
		}
		for i := 1; i <= 5; i++ {
			i := i
			if d.trySubmit(func() { result <- i }, func() { result <- 0 }) != (i <= 4) {
				t.Fatal("unbounded queue")
			}
		}
		if !expire {
			close(release)
		}
		for i := 1; i <= 4; i++ {
			select {
			case n := <-result:
				if (expire && n != 0) || (!expire && n != i) {
					t.Fatalf("position %d, expired %v, received %d", i, expire, n)
				}
			case <-time.After(time.Second):
				t.Fatal("missing response")
			}
		}
		if expire {
			close(release)
		}
		until := time.Now().Add(time.Second)
		for !d.trySubmit(func() { result <- 6 }, func() { result <- -1 }) {
			if time.Now().After(until) {
				t.Fatal("queue failed to drain")
			}
			time.Sleep(time.Millisecond)
		}
		select {
		case n := <-result:
			if n != 6 {
				t.Fatalf("expired request ran after BUSY: %d", n)
			}
		case <-time.After(time.Second):
			t.Fatal("new request did not run")
		}
	}
}

func TestProtocolUpdatePreservesCredentialsAndUnknownFields(t *testing.T) {
	old, _ := os.Getwd()
	os.Chdir(t.TempDir())
	defer os.Chdir(old)
	raw := []byte(`{"addr":"localhost:6365","secret":"fixture","tls":1,"legacy_query_secret":true,"custom":{"flag":true}}`)
	os.WriteFile("config.json", raw, 0600)
	oldMask := xservice.ProtocolMask()
	defer xservice.SetProtocolBlock(oldMask&1, (oldMask>>1)&1, (oldMask>>2)&1)
	xservice.SetProtocolBlock(0, 1, 0)
	w := &WebSocketReporter{addr: "localhost:6365", secret: "fixture"}
	var applied nftforward.ProtocolState
	if err := w.applyProtocol(map[string]int{"http": 1}, "", &applied); err != nil {
		t.Fatal(err)
	}
	out, _ := os.ReadFile("config.json")
	var c map[string]any
	json.Unmarshal(out, &c)
	if c["tls"] != float64(1) || c["http"] != float64(1) || c["secret"] != "fixture" || c["custom"] == nil || c["legacy_query_secret"] != true {
		t.Fatal("fields lost")
	}
	if applied.Mask != 3 || applied.Status != "applied" || len(applied.VerifiedFamilies) != 0 {
		t.Fatal(applied)
	}
	for _, bad := range []any{map[string]int{"http": 2}, map[string]int{"socks": -1}, map[string]any{"tls": nil}, map[string]int{"typo": 1}, map[string]int{}} {
		if w.applyProtocol(bad, "", &applied) == nil {
			t.Fatal("accepted invalid patch")
		}
	}
	for _, bad := range []string{`{"addr":"localhost:6365","secret":"fixture","http":0}`, `{"addr":"x","http":0}`, `{"addr":"x","secret":"k","http":null}`, `{"addr":"x","secret":"k","http":4}`} {
		os.WriteFile("config.json", []byte(bad), 0600)
		if w.applyProtocol(map[string]int{"http": 1}, "", &applied) == nil {
			t.Fatal("overwrote invalid config")
		}
		if f, _ := os.ReadFile("config.json"); string(f) != bad {
			t.Fatal("changed broken config")
		}
	}
	invalid := []byte("{")
	os.WriteFile("config.json", invalid, 0600)
	if w.applyProtocol(map[string]int{"http": 0}, "", &applied) == nil {
		t.Fatal("accepted broken config")
	}
	out, _ = os.ReadFile("config.json")
	if string(out) != "{" {
		t.Fatal("invalid file overwritten")
	}
}

func TestPerNamePauseConfirmsOrphanAndUnaffectedService(t *testing.T) {
	old, _ := os.Getwd()
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	config.Set(&config.Config{})
	for _, name := range []string{"tracked", "orphan"} {
		svc := config.ServiceConfig{Name: name, Addr: "127.0.0.1:0", Handler: &config.HandlerConfig{Type: "tcp"}, Listener: &config.ListenerConfig{Type: "tcp"}}
		if err := createServices(createServicesRequest{Data: []config.ServiceConfig{svc}}); err != nil {
			t.Fatal(err)
		}
		defer registry.ServiceRegistry().Unregister(name)
	}
	config.OnUpdate(func(c *config.Config) error { c.Services = c.Services[:1]; return nil })
	for _, invalid := range [][]string{nil, {"tracked", " tracked"}, {"tracked", ""}, {"tracked", "tracked"}} {
		states, err := servicestate.ConfirmPause(invalid)
		if err == nil || len(states) != 0 || registry.ServiceRegistry().Get("tracked") == nil {
			t.Fatal("invalid batch changed listener", invalid)
		}
	}
	states, err := servicestate.ConfirmPause([]string{"absent", "tracked", "orphan"})
	if err != nil || states["absent"] != "absent" || states["tracked"] != "stopped" || states["orphan"] != "absent" {
		t.Fatalf("%v %v", states, err)
	}
	for _, name := range []string{"tracked", "orphan"} {
		if registry.ServiceRegistry().Get(name) != nil {
			t.Fatal("still running", name)
		}
	}
}

func TestManagedDestinationContract(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:80", "[::1]:80", "host:80", "test.example:80"} {
		if got, err := normalizeDestination(addr); err != nil || got != addr {
			t.Fatal(addr, got, err)
		}
	}
	if got, err := normalizeDestination("host:00080"); got != "host:80" || err != nil {
		t.Fatal(got, err)
	}
	for _, addr := range []string{"123:80", "010.0.0.1:80", "[1.2.3.4]:80", "host:65536", "x..y:20"} {
		if _, err := normalizeDestination(addr); err == nil {
			t.Fatal(addr)
		}
	}
}

func TestHandlerTLSFailureReleasesListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	svc := config.ServiceConfig{Name: "tls-error", Addr: addr, Listener: &config.ListenerConfig{Type: "tcp"}, Handler: &config.HandlerConfig{Type: "tcp", TLS: &config.TLSConfig{CertFile: "missing-fixture-certificate"}}}
	if err := createServices(createServicesRequest{Data: []config.ServiceConfig{svc}}); err == nil {
		t.Fatal("expected TLS initialization failure")
	}
	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
}

func TestSaveFailureRollsBackConfigurationAndActualListener(t *testing.T) {
	old, _ := os.Getwd()
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	config.Set(&config.Config{})
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	probe.Close()
	svc := config.ServiceConfig{Name: "rollback", Addr: addr, Listener: &config.ListenerConfig{Type: "tcp"}, Handler: &config.HandlerConfig{Type: "tcp"}}
	if err := createServices(createServicesRequest{Data: []config.ServiceConfig{svc}}); err != nil {
		t.Fatal(err)
	}
	defer registry.ServiceRegistry().Unregister(svc.Name)
	before, _ := json.Marshal(config.Global().Services)
	if err := os.Rename("gost.json", "preserved.json"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("gost.json", 0700); err != nil {
		t.Fatal(err)
	}
	states, err := servicestate.ConfirmPause([]string{svc.Name})
	if err == nil || states[svc.Name] != "unconfirmed" {
		t.Fatal("unconfirmed persistence was accepted")
	}
	after, _ := json.Marshal(config.Global().Services)
	if string(before) != string(after) {
		t.Fatal("rollback changed old configuration")
	}
	client, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal("old listener lost", err)
	}
	client.Close()
}

func TestPauseClosesOnlyCommittedTCPConnections(t *testing.T) {
	old, _ := os.Getwd()
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)
	config.Set(&config.Config{})
	echo, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		for {
			c, err := echo.Accept()
			if err != nil {
				return
			}
			go func() { io.Copy(c, c); c.Close() }()
		}
	}()
	tmp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := tmp.Addr().String()
	tmp.Close()
	svc := config.ServiceConfig{Name: " 1_2_3_tls ", Addr: addr, Listener: &config.ListenerConfig{Type: "tcp"}, Handler: &config.HandlerConfig{Type: "tcp"}, Forwarder: &config.ForwarderConfig{Nodes: []*config.ForwardNodeConfig{{Name: "dst", Addr: echo.Addr().String()}}}}
	if err := createServices(createServicesRequest{Data: []config.ServiceConfig{svc}}); err != nil {
		t.Fatal(err)
	}
	const name = "1_2_3_tls"
	defer registry.ServiceRegistry().Unregister(name)
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	roundTrip := func() {
		t.Helper()
		c.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		b := make([]byte, 1)
		if _, err := io.ReadFull(c, b); err != nil || b[0] != 'x' {
			t.Fatal("connection unavailable", err)
		}
	}
	roundTrip()
	if err := os.Rename("gost.json", "previous.json"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("gost.json", 0700); err != nil {
		t.Fatal(err)
	}
	if err := pauseServices(pauseServicesRequest{Services: []string{name}}); err == nil {
		t.Fatal("expected save failure")
	}
	roundTrip()
	if err := os.Remove("gost.json"); err != nil {
		t.Fatal(err)
	}
	if err := pauseServices(pauseServicesRequest{Services: []string{name}}); err != nil {
		t.Fatal(err)
	}
	c.SetDeadline(time.Now().Add(time.Second))
	_, err = c.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("connection survived committed pause")
	}
	if n, ok := err.(net.Error); ok && n.Timeout() {
		t.Fatal("socket did not close")
	}
}

func TestAbandonedConnections(t *testing.T) {
	if logger.Default() == nil {
		logger.SetDefault(xlogger.NewLogger())
	}
	for _, mode := range []string{"create-rollback", "resume-rollback", "orphan-rollback", "update-to-paused"} {
		t.Run(mode, func(t *testing.T) {
			previous, _ := os.Getwd()
			if err := os.Chdir(t.TempDir()); err != nil {
				t.Fatal(err)
			}
			defer os.Chdir(previous)
			config.Set(&config.Config{})
			target, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer target.Close()
			go func() {
				for {
					remote, e := target.Accept()
					if e != nil {
						return
					}
					go func() { defer remote.Close(); io.Copy(remote, remote) }()
				}
			}()
			addr, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			endpoint := addr.Addr().String()
			addr.Close()
			a := config.ServiceConfig{Name: "controlled", Addr: endpoint, Listener: &config.ListenerConfig{Type: "tcp"}, Handler: &config.HandlerConfig{Type: "tcp"}, Forwarder: &config.ForwarderConfig{Nodes: []*config.ForwardNodeConfig{{Name: "dst", Addr: target.Addr().String()}}}}
			defer registry.ServiceRegistry().Unregister(a.Name)
			var connection net.Conn
			connect := func() {
				t.Helper()
				connection, err = net.DialTimeout("tcp", endpoint, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { connection.Close() })
				connection.SetDeadline(time.Now().Add(2 * time.Second))
				if _, err := connection.Write([]byte("y")); err != nil {
					t.Fatal(err)
				}
				var reply [1]byte
				if _, err := io.ReadFull(connection, reply[:]); err != nil || reply[0] != 'y' {
					t.Fatalf("candidate not serving: %v", err)
				}
			}
			if mode == "create-rollback" || mode == "resume-rollback" {
				ready, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()
				tcp := registry.ListenerRegistry().Get("tcp")
				const gate = "controlled-second-listener"
				err = registry.ListenerRegistry().Register(gate, func(opts ...listener.Option) listener.Listener { close(ready); <-release; return tcp(opts...) })
				if err != nil {
					t.Fatal(err)
				}
				defer registry.ListenerRegistry().Unregister(gate)
				b := a
				b.Name = "second"
				b.Listener = &config.ListenerConfig{Type: gate}
				done := make(chan error, 1)
				if mode == "resume-rollback" {
					a.Metadata = map[string]any{"paused": true}
					b.Metadata = map[string]any{"paused": true}
					config.Set(&config.Config{Services: []*config.ServiceConfig{&a, &b}})
					go func() { done <- servicestate.Change("resume", nil, []string{a.Name, b.Name}, true) }()
				} else {
					go func() { done <- servicestate.Change("create", []config.ServiceConfig{a, b}, nil, true) }()
				}
				select {
				case <-ready:
				case <-time.After(3 * time.Second):
					t.Fatal("second listener did not reach barrier")
				}
				connect()
				unblock()
				select {
				case e := <-done:
					if e == nil {
						t.Fatal("second bind should fail")
					}
				case <-time.After(3 * time.Second):
					t.Fatal("rollback timed out")
				}
			} else {
				if err := createServices(createServicesRequest{Data: []config.ServiceConfig{a}}); err != nil {
					t.Fatal(err)
				}
				connect()
				if mode == "orphan-rollback" {
					config.Set(&config.Config{})
					if err := os.Rename("gost.json", "previous.json"); err != nil {
						t.Fatal(err)
					}
					if err := os.Mkdir("gost.json", 0700); err != nil {
						t.Fatal(err)
					}
					if err := servicestate.Change("delete", nil, []string{a.Name}, true); err == nil {
						t.Fatal("expected save failure")
					}
				} else {
					a.Metadata = map[string]any{"paused": true}
					if err := servicestate.Change("update", []config.ServiceConfig{a}, nil, false); err != nil {
						t.Fatal(err)
					}
				}
			}
			if registry.ServiceRegistry().Get(a.Name) != nil {
				t.Fatal("abandoned listener remains")
			}
			connection.SetReadDeadline(time.Now().Add(time.Second))
			var data [1]byte
			if _, err := connection.Read(data[:]); err == nil {
				t.Fatal("abandoned connection live")
			} else if n, ok := err.(net.Error); ok && n.Timeout() {
				t.Fatal("connection did not close")
			}
			if ln, e := net.Listen("tcp", endpoint); e != nil {
				t.Fatal(fmt.Errorf("listener not released: %w", e))
			} else {
				ln.Close()
			}
		})
	}
}
