package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/core/logger"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/loader"
	chainparser "github.com/go-gost/x/config/parsing/chain"
	"github.com/go-gost/x/config/servicestate"
	"github.com/go-gost/x/meter"
	"github.com/go-gost/x/registry"
	"github.com/go-gost/x/service"
)

func TestMeterRealListeners(t *testing.T) {
	url := os.Getenv("FC_BILLING_URL")
	if url == "" {
		t.Skip("isolated panel fixture only")
	}
	var cases []struct {
		Meter               wire.Meter
		Wallet              wire.Wallet
		Price               wire.Price
		Protocol, Operation string
		Dual                bool
	}
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	must(json.NewDecoder(os.Stdin).Decode(&cases))
	service.SetHTTPReportURL(url, "test-entries")
	service.SetReportSession("client")
	defer service.ClearReportSession("client")
	cfg := &config.Config{}
	config.Set(cfg)
	must(loader.Load(cfg))
	tcp, e := net.Listen("tcp", "127.0.0.1:0")
	must(e)
	defer tcp.Close()
	go func() {
		for {
			c, e := tcp.Accept()
			if e != nil {
				return
			}
			go func() { defer c.Close(); io.Copy(c, c) }()
		}
	}()
	udp, e := net.ListenPacket("udp", "127.0.0.1:0")
	must(e)
	defer udp.Close()
	go func() {
		p := make([]byte, 8192)
		for {
			n, addr, e := udp.ReadFrom(p)
			if e != nil {
				return
			}
			udp.WriteTo(p[:n], addr)
		}
	}()
	for _, tc := range cases {
		m := tc.Meter
		k := m.Stream
		name := m.ServiceName
		proto := tc.Protocol
		t.Log(proto, tc.Dual, tc.Operation, name)
		dir := t.TempDir()
		b, e := meter.Open(dir, k.Site, true)
		must(e)
		collector := service.NewCollector(b)
		service.SetCollector(collector)
		terms, e := meter.FromWallet(m, tc.Price, 1, tc.Wallet)
		must(e)
		must(collector.Arm(m, terms, time.Now().UnixMilli()))
		addr := tcp.Addr().String()
		if proto == "udp" {
			addr = udp.LocalAddr().String()
		}
		target := &config.ForwarderConfig{Nodes: []*config.ForwardNodeConfig{{Name: "echo", Addr: addr}}}
		entry := config.ServiceConfig{Name: name, Addr: "127.0.0.1:0", Listener: &config.ListenerConfig{Type: proto}, Handler: &config.HandlerConfig{Type: proto}, Forwarder: target}
		if proto == "udp" {
			entry.Listener.Metadata = map[string]any{"keepAlive": true, "ttl": "60s", "readBufferSize": "65535"}
		}
		exit := strings.TrimSuffix(name, "_"+proto) + "_tls"
		if tc.Dual {
			out := config.ServiceConfig{Name: exit, Addr: "127.0.0.1:0", Handler: &config.HandlerConfig{Type: "relay"}, Listener: &config.ListenerConfig{Type: "tls"}, Forwarder: target}
			must(servicestate.Change("create", []config.ServiceConfig{out}, nil, false))
			dst := registry.ServiceRegistry().Get(exit)
			if dst.(interface{ TrafficTail() *service.TrafficTail }).TrafficTail() != nil {
				t.Fatal("metered exit")
			}
			node := &config.NodeConfig{Name: "exit", Addr: dst.Addr().String(), Dialer: &config.DialerConfig{Type: "tls"}, Connector: &config.ConnectorConfig{Type: "relay"}}
			ch := &config.ChainConfig{Name: name + "-chain", Hops: []*config.HopConfig{{Name: "h", Nodes: []*config.NodeConfig{node}}}}
			handler, e := chainparser.ParseChain(ch, logger.Default())
			must(e)
			must(registry.ChainRegistry().Register(ch.Name, handler))
			entry.Handler.Chain = ch.Name
			entry.Forwarder = nil
		}
		start := time.Now()
		must(servicestate.Change("create", []config.ServiceConfig{entry}, nil, false))
		send := func() {
			t.Helper()
			svc := registry.ServiceRegistry().Get(name)
			c, e := net.DialTimeout(proto, svc.Addr().String(), 2*time.Second)
			must(e)
			defer c.Close()
			c.SetDeadline(time.Now().Add(2 * time.Second))
			pkt := bytes.Repeat([]byte{0x65}, 128)
			_, e = c.Write(pkt)
			must(e)
			out := make([]byte, len(pkt))
			_, e = io.ReadFull(c, out)
			must(e)
			if !bytes.Equal(out, pkt) {
				t.Fatal("payload changed")
			}
		}
		upload := func() {
			t.Helper()
			p, ok, e := b.Packet(k, service.FitsSettlement)
			must(e)
			if !ok || p.RawEnd.D-p.RawStart.D != 128 || p.RawEnd.U-p.RawStart.U != 128 {
				t.Fatalf("amount %v %v %v", ok, p.RawStart, p.RawEnd)
			}
			ctx := context.Background()
			if _, e = service.SendSettlement(ctx, p); e == nil {
				t.Fatal("ack intentionally lost")
			}
			retry, ok, e := b.Packet(k, service.FitsSettlement)
			must(e)
			if !ok || !reflect.DeepEqual(p, retry) {
				t.Fatal("changed request")
			}
			a, e := service.SendSettlement(ctx, retry)
			must(e)
			must(b.Confirm(a))
		}
		stop := func(op string) {
			t.Helper()
			svc := registry.ServiceRegistry().Get(name)
			tail := svc.(interface{ TrafficTail() *service.TrafficTail }).TrafficTail()
			if tail == nil {
				t.Fatal("entry no meter")
			}
			if op == "port" {
				hold, e := net.Listen("tcp", "127.0.0.1:0")
				must(e)
				entry.Addr = hold.Addr().String()
				hold.Close()
				must(servicestate.Change("update", []config.ServiceConfig{entry}, nil, false))
				must(servicestate.Change("delete", nil, []string{name}, false))
			} else if op == "shutdown" {
				if s, ok := svc.(interface {
					Connections() *service.TCPConnections
				}); ok {
					s.Connections().CloseActiveTCP()
				}
				registry.ServiceRegistry().Unregister(name)
			} else if op == "switch" {
				must(servicestate.DeleteForHandoff([]string{name}, func(string) {}, func(_ string, p *service.TrafficTail) {
					if p != tail {
						t.Fatal("wrong handoff")
					}
				}))
			} else {
				if op != "pause" {
					op = "delete"
				}
				must(servicestate.Change(op, nil, []string{name}, false))
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			must(tail.Flush(ctx))
			must(collector.Flush(ctx))
		}
		send()
		if time.Since(start) >= 5*time.Second {
			t.Fatal("not before first periodic report")
		}
		if tc.Operation == "ongoing" {
			// The client may receive the echo before the server's Write
			// returns and increments its output counter. Sample this complete
			// round trip only after both counters are observable.
			deadline := time.Now().Add(time.Second)
			for {
				sample, err := collector.Read(k, time.Now().UnixMilli())
				must(err)
				if sample.Physical.D >= 128 && sample.Physical.U >= 128 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("incomplete listener counters: %v", sample.Physical)
				}
				time.Sleep(time.Millisecond)
			}
			now := time.Now().UnixMilli()
			if errs := collector.Tick(now, now, false); len(errs) != 0 {
				t.Fatal(errs)
			}
			upload()
			send()
			stop("delete")
		} else {
			stop(tc.Operation)
			if tc.Operation == "pause" || tc.Operation == "shutdown" {
				upload()
				if tc.Operation == "shutdown" {
					must(b.Close())
					b, e = meter.Open(dir, k.Site, false)
					must(e)
					collector = service.NewCollector(b)
					service.SetCollector(collector)
					must(collector.Arm(m, terms, time.Now().UnixMilli()))
					must(servicestate.Change("update", []config.ServiceConfig{entry}, nil, false))
				} else {
					must(servicestate.Change("resume", nil, []string{name}, false))
				}
				send()
				stop("delete")
			}
		}
		must(collector.Retire(m, tc.Operation, "listener-closed", time.Now().UnixMilli()))
		upload()
		if len(b.Due()) != 0 {
			t.Fatal("old meter not final")
		}
		if tc.Dual {
			must(servicestate.Change("delete", nil, []string{exit}, false))
			registry.ChainRegistry().Unregister(entry.Handler.Chain)
		}
		must(b.Close())
		service.SetCollector(nil)
	}
}
