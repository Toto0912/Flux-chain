package httpapi

import (
	"slices"
	"strings"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
)

func TestChainEndpointValidation(t *testing.T) {
	a := Row{"name": "demo", "inNodeId": 1, "remoteAddr": " EXAMPLE.test.:80\r\n [2001:db8::2]:0080,EXAMPLE.test.:81\n", "hops": []route.Hop{{NodeIDs: []int64{2, 3}}, {NodeIDs: []int64{4}}}}
	f, e := chainInput(a, nil)
	if e != nil || f.S("remote_addr") != "EXAMPLE.test.:80,[2001:db8::2]:80,EXAMPLE.test.:81" || f.I("in_port") != 0 {
		t.Fatal(f, e)
	}
	for _, proto := range []string{"quic", "tcp", "udp", "tls"} {
		for _, strategy := range []string{"round", "latency", "fifo", "rand"} {
			b := a.Copy()
			b["strategy"] = strategy
			b["protocol"] = proto
			b["probePlan"] = "full"
			if r, err := chainInput(b, nil); err != nil || r.S("strategy") != strategy || r.Has("probe_plan") {
				t.Fatal(r, err)
			}
		}
	}
	for _, h := range [][][]int64{{{1}}, {{2, 2}}, {{2}, {2}}, {{3}, {2}, {3}}, {{3}, {}}, {{0}}} {
		b := a.Copy()
		var list []route.Hop
		for _, g := range h {
			list = append(list, route.Hop{NodeIDs: g})
		}
		b["hops"] = list
		if _, err := chainInput(b, nil); err == nil {
			t.Error(h)
		}
	}
	for k, bad := range map[string][]any{
		"protocol":   {"h2", "http", "kcp"},
		"strategy":   {"hash", "other"},
		"inPort":     {0, 65536, -1, 1.5},
		"probeMode":  {"udp_echo", "udp_stun", "ping"},
		"remoteAddr": {"a:1,b:2,c:3,d:4,e:5", "a..b:80", "test..:80", "A.test.:80,a.test:080", "[::ffff:192.0.2.5]:1,192.0.2.5:1", "[2001:db8::1]:80,[2001:0db8::1]:80"},
	} {
		for _, v := range bad {
			b := a.Copy()
			b[k] = v
			if _, err := chainInput(b, nil); err == nil {
				t.Errorf("accepted %s=%v", k, v)
			}
		}
	}
	delete(a, "remoteAddr")
	a["targetHost"] = "other.test"
	a["targetPort"] = 84
	if _, err := chainInput(a, f); err == nil {
		t.Error("legacy update discarded targets")
	}
	if got := route.Targets(Row{"remote_addr": "EXAMPLE.test.:80,example.test.:080,example.test.:81,[2001:db8::1]:80,[2001:0db8::1]:80"}); !slices.Equal(got, []string{"EXAMPLE.test.:80", "example.test.:81", "[2001:db8::1]:80"}) {
		t.Fatal(got)
	}
}

func TestLoopAndHealthScope(t *testing.T) {
	node := Row{"id": 3, "server_ip": "EDGE.example.", "ip": "192.0.2.2, 192.0.2.3"}
	remote := "127.0.9.4:1,[::1]:2,localhost.:3,[::]:4,0.0.0.0:5,192.0.2.2:6,[::ffff:192.0.2.3]:7,edge.example:8,[2001:db8::1]:9,203.0.113.9:10"
	for _, id := range []int64{3, 4} {
		skip := loops(node, id, remote, "[2001:db8::1]")
		for p := int64(1); p <= 11; p++ {
			if skip[p] != (p <= 9 && (p > 5 || id == 3)) {
				t.Error(id, p, skip)
			}
		}
	}
	dst := "a.test:1,a.test:2,b.test:3"
	for mode, n := range map[string]int{"stun": 1, "echo": 3, "echo_fixed": 2} {
		b := Row{"targetHealth": Row{"enabled": true, "tcp": false, "udpMode": mode, "udpTargets": Row{"a.test:1": "a.test:53", "stale:1": "other.test:25"}, "intervalSeconds": 5, "timeoutSeconds": 2}}
		v, err := health(b, nil, strings.Split(dst, ","), "fifo")
		if err != nil {
			t.Fatal(err)
		}
		o := readHealth(Row{"target_health_config": v})
		if o.load(dst) != 400*n || len(o.Targets) > 1 || mode != "echo" && len(o.Targets) != 0 {
			t.Fatal(mode, o, o.load(dst))
		}
	}
}

func TestEchoPortUpdate(t *testing.T) {
	a := Row{"name": "demo", "inNodeId": 1, "remoteAddr": "game.test:443", "hops": []route.Hop{{NodeIDs: []int64{2}}}, "protocol": "udp", "probeMode": "udp_echo"}
	old, err := chainInput(a, nil)
	if err != nil || old.I("udp_echo_port") != 19302 {
		t.Fatal(old, err)
	}
	old["udp_echo_port"] = 19332
	if r, e := chainInput(a, old); e != nil || r.I("udp_echo_port") != 19332 {
		t.Fatal(r, e)
	}
	for _, test := range []struct {
		input any
		want  int64
	}{{nil, 19302}, {19303, 19303}, {0, 0}, {65536, 0}, {1.1, 0}} {
		for _, base := range []Row{nil, old} {
			a["udpEchoPort"] = test.input
			r, e := chainInput(a, base)
			if (e != nil) != (test.want == 0) || r.I("udp_echo_port") != test.want {
				t.Errorf("%v: %v %v", test.input, r, e)
			}
		}
	}
}

func TestHealthRoundTrip(t *testing.T) {
	const legacy = `{"intervalSeconds":120,"tcp":true,"udpMode":"off","enabled":true,"timeoutSeconds":2,"switchThresholdMs":83}`
	targets := []string{"game.test:443", "team.test:443"}
	for _, strategy := range []string{"fifo", "latency"} {
		row := Row{"strategy": strategy, "remote_addr": strings.Join(targets, ","), "target_health_config": legacy}
		public := row.Copy()
		presentHealth(public)
		cfg, ok := public["target_health"].(healthOptions)
		if !ok || !cfg.Enabled || cfg.Interval != 120 || public.Has("target_health_config") {
			t.Fatal(public)
		}
		for _, b := range []Row{{}, {"targetHealth": cfg}} {
			if got, err := health(b, row, targets, strategy); err != nil || got != legacy {
				t.Fatalf("%s redeployment: %v %v", strategy, got, err)
			}
		}
		if got, err := health(Row{"targetHealth": Row{"enabled": false}}, row, targets, strategy); got != nil || (err != nil) != (strategy == "latency") {
			t.Fatal(got, err)
		}
		row["target_health_config"] = "bad"
		if _, err := health(Row{}, row, targets, strategy); err == nil {
			t.Fatal("overwrote invalid configuration")
		}
		presentHealth(row)
		if !row.Bool("target_health_invalid") || row.Has("target_health_config") {
			t.Fatal(row)
		}
	}
}

func TestDrainProbePortHandoff(t *testing.T) {
	// Two routes share one relay. Its two TCP companions remain bound
	// while GOST preflights both business sockets on the same node.
	d := route.Definition{Rule: Row{}, ID: 1, Entry: 1, Protocol: "udp", Mode: "tcp", Groups: []route.Hop{{NodeIDs: []int64{2}}, {NodeIDs: []int64{3, 4}}}, Nodes: map[int64]Row{}}
	for _, id := range []int64{2, 3, 4} {
		d.Nodes[id] = Row{"id": id, "port_sta": 13300, "port_end": 13303}
	}
	p := occupied{}
	p.add(2, 13301)
	p.add(2, 13303)
	for _, mode := range []string{"tcp", "udp_echo"} {
		d.Mode = mode
		l, e := allocateChainPorts(d, occupied{}, nil, p)
		if e != nil {
			t.Fatal(e)
		}
		var ports []int
		for _, ep := range l.Endpoints {
			if ep.ID == 2 {
				ports = append(ports, ep.Port)
				if mode == "udp_echo" && !p[ep.ID][int64(ep.Probe)] {
					t.Fatal(ep.Probe)
				}
			}
		}
		if !slices.Equal(ports, []int{13300, 13302}) {
			t.Fatal(ports)
		}
	}
}
