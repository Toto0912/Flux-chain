package engine

import (
	"fmt"
	"slices"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
)

func example(t *testing.T, policy string) Chain {
	t.Helper()
	names := []string{"203.0.113.8:443"}
	if policy != "fifo" {
		names = append(names, "game.test:444")
	}
	targets, e := Parse(names, 4)
	if e != nil {
		t.Fatal(e)
	}
	d := route.Definition{ID: 37, Entry: 1, Port: 15155, Protocol: "udp", Strategy: policy, Mode: "tcp", NFT: true, Targets: names,
		Nodes: map[int64]route.Row{}, Rule: route.Row{}, Groups: []route.Hop{{NodeIDs: []int64{2, 3}}, {NodeIDs: []int64{4, 5}}}}
	b := map[int64]Binding{}
	for _, id := range d.Members() {
		ip := fmt.Sprintf("192.0.2.%d", id)
		d.Nodes[id] = route.Row{"server_ip": ip, "name": fmt.Sprint(id)}
		b[id] = Binding{ip, ip}
	}
	b[1] = Binding{"10.0.0.1", "10.0.0.1"}
	b[4] = Binding{"192.0.2.4", "192.0.2.104"}
	m := map[int64]int{}
	l, err := route.Allocate(d, func(id int64, _ string, _ int) (int, error) { m[id]++; return m[id] + 12000, nil })
	if err != nil {
		t.Fatal(err)
	}
	return Chain{Layout: l, Targets: targets, Bindings: b}
}
func TestNftPlan(t *testing.T) {
	for _, strategy := range []string{"fifo", "latency"} {
		c := example(t, strategy)
		stamp := Stamp{Rev: 31, Lease: 120, Binding: "entry", Meter: 11}
		l := c.Layout
		target := l.Targets[len(l.Targets)-1]
		groups, ports, err := c.Compile(stamp, 0, target)
		if err != nil {
			t.Fatal(err)
		}
		n, probe, e := Costs(l.Definition)
		if e != nil || probe != 6 || n != 1+6*len(l.Targets) {
			t.Fatal(n, probe, e)
		}
		rows, count, services := 0, 0, 0
		for id, items := range groups {
			rows += len(items)
			count += len(ports[id])
			for _, it := range items {
				if it.ProbePort > 0 {
					services++
					if it.Transport != "tcp" || !slices.Contains(ports[id], it.ProbePort) {
						t.Fatal("bad probe listener")
					}
				}
				if it.Generation != 31 || it.Listen.IP != c.Bindings[id].Listen || it.SNAT != c.Bindings[id].SNAT {
					t.Fatal(it)
				}
				switch it.Role {
				case "entry":
					if it.BindingID != "entry" || it.MeterEpoch != 11 || it.Billing != "chain" || it.Next.IP != "192.0.2.2" {
						t.Fatal(it)
					}
					if strategy == "latency" && it.Next.Port != 12003 {
						t.Fatal("target pin missing")
					}
				case "exit":
					if it.Billing != "diagnostic" || it.BindingID != "" || !slices.Equal(it.AllowedPeers, []string{"192.0.2.2", "192.0.2.3"}) || len(it.Targets) != 1 {
						t.Fatal(it)
					}
					if strategy == "latency" && it.Listen.Port == 12003 && it.Targets[0].TargetID != "T2" {
						t.Fatal("wrong exit slot")
					}
				case "relay":
					if it.Billing != "diagnostic" || !slices.Equal(it.AllowedPeers, []string{"192.0.2.1"}) {
						t.Fatal("public peer replaced with local address", it)
					}
				default:
					t.Fatal("unexpected role")
				}
			}
		}
		if len(groups) != 5 || rows != n*2 || services != probe || count != n+probe {
			t.Fatal(rows, services, count)
		}
		if groups[1][0].ResourceID != "ch-37-entry-tcp-g31" || groups[2][0].ResourceID != "ch-37-2_4-tcp-g31" {
			t.Fatal("unexpected identity")
		}
		if len(ResourceID(999, 19, route.Hash("a")+route.Hash("b"), "tcp")) > 128 {
			t.Fatal("identity too long")
		}
		c.Layout.Paths[0].Hops[0].Port++
		if _, _, e := c.Compile(stamp, 0, target); e == nil {
			t.Fatal("invalid endpoint accepted")
		}
	}
}
func TestAddressFamily(t *testing.T) {
	for _, x := range []string{"[::1]:443", "[::ffff:127.0.0.1]:8080", "169.254.169.254:80", "255.0.0.1:1", "999.999.999.999:22", "foo.localhost.:443", "localhost:80", "0.0.0.0:80", "[fe80::1]:3"} {
		if _, e := Parse([]string{x}, 0); e == nil {
			t.Fatal(x)
		}
	}
	targets, e := Parse([]string{"[2001:db8::8]:443", "HK.Example.:443"}, 0)
	if e != nil || targets.Family != 6 || !targets.Domain || targets.Items[1].Host != "hk.example" {
		t.Fatal(targets, e)
	}
	if _, e = Parse([]string{"[2001:db8::8]:443", "192.0.2.6:443"}, 0); e == nil {
		t.Fatal("mixed families")
	}
}
