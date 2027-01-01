package route

import (
	"fmt"
	"slices"
	"testing"
)

func grid(t *testing.T, proto, mode, policy string) *Graph {
	t.Helper()
	d := Definition{ID: 7, Entry: 1, Port: 7000, Nodes: map[int64]Row{}, Rule: Row{}, Protocol: proto, Mode: mode, Strategy: policy,
		Groups: []Hop{{[]int64{2, 3}}, {[]int64{4, 5}}}, Targets: []string{"game.test:114", "team.test:115"}, Hosts: []string{"game.test", "team.test"}, Echo: 19302, Timeout: 3000, Threshold: 10}
	used := map[int64]int{}
	for _, n := range d.Members() {
		d.Nodes[n] = Row{"name": fmt.Sprint("n", n), "server_ip": fmt.Sprintf("192.0.2.%d", n)}
	}
	l, err := Allocate(d, func(id int64, _ string, _ int) (int, error) { used[id]++; return 10000 + used[id], nil })
	if err != nil {
		t.Fatal(err)
	}
	d.Rule["paths_json"] = Encode(l.Paths)
	d.Rule["endpoint_ports_json"] = Encode(l.PortData())
	l, err = Load(d)
	if err != nil {
		t.Fatal(err)
	}
	g, err := Plan(l)
	if err != nil {
		t.Fatal(err)
	}
	return g
}
func okMS(n float64) Reading { return Reading{State: "UP", MS: Num(n), At: 50} }
func upEdges(g *Graph) Results {
	r := Results{}
	for _, e := range g.Primary {
		r[e.ID] = Sample{Reading: okMS(2)}
	}
	return r
}
func control(g *Graph, values map[Pair]float64) *Verification {
	r := upEdges(g)
	v := g.Decision(r, g.Targets[0], 10)
	v.Verify(func(ps []Pair) []Reading {
		out := make([]Reading, len(ps))
		for i, p := range ps {
			if value, ok := values[p]; !ok {
				out[i] = Reading{State: "DOWN"}
			} else if value < 0 {
				out[i] = Reading{State: "UNKNOWN"}
			} else {
				out[i] = okMS(value)
			}
		}
		return out
	})
	return v
}
func TestThresholdAndFailure(t *testing.T) {
	for _, policy := range []string{"fifo", "latency", "round", "rand"} {
		t.Run(policy, func(t *testing.T) {
			g := grid(t, "tcp", "tcp", policy)
			for _, tc := range []struct {
				improve float64
				want    int
			}{{0, 0}, {9, 0}, {10, 0}, {11, 1}} {
				v := control(g, map[Pair]float64{{0, 0}: 50, {1, 0}: 50 - tc.improve})
				if !v.Verified() || v.Winner.Path != tc.want {
					t.Fatal(v.Winner, tc)
				}
			}
			if v := control(g, nil); v.Verified() || v.Winner.Path != 0 || v.Reason(false) != "NO_VERIFIED_PATH" {
				t.Fatal("all down", v.Winner)
			}
			if v := control(g, map[Pair]float64{{2, 0}: 88, {3, 1}: 112}); !v.Verified() || v.Winner.Path != 2 {
				t.Fatal("recovery", v.Winner)
			}
			if v := control(g, map[Pair]float64{{0, 0}: -1, {1, 0}: 1}); v.Verified() || !v.Uncertain {
				t.Fatal("unknown evidence used")
			}
		})
	}
}
func TestCoverageAndPin(t *testing.T) {
	vals := map[Pair]float64{{0, 0}: 1, {1, 0}: 200, {1, 1}: 150, {2, 1}: 4}
	for _, policy := range []string{"round", "rand"} {
		v := control(grid(t, "quic", "udp_echo", policy), vals)
		if v.Winner.Path != 1 {
			t.Fatalf("fewer reachable columns won %v", v.Winner)
		}
	}
	for _, policy := range []string{"fifo", "latency"} {
		g := grid(t, "udp", "udp_echo", policy)
		g.Targets = append(g.Targets, "game.test:443")
		if g.BusinessTarget(0, "game.test:443") != "game.test:443" || g.BusinessTarget(1, "game.test:443") != "team.test:115" {
			t.Fatal("echo host lost business target")
		}
		v := control(g, map[Pair]float64{{0, 0}: 50, {1, 1}: 10})
		if policy == "fifo" && v.Winner != (Pair{0, 0}) || policy == "latency" && v.Winner != (Pair{1, 1}) {
			t.Fatal(policy, v.Winner)
		}
		if policy == "latency" {
			var d = Row{"control": true}
			v.Compare(d, upEdges(g))
			if !d.Bool("comparisonValid") || d.Bool("shortlistHit") || d.I("missCostMs") != 40 {
				t.Fatal(d)
			}
		}
	}
}
func TestScopedSampling(t *testing.T) {
	for _, tc := range []struct {
		proto, mode string
		count       int
	}{{"udp", "udp_echo", 10}, {"udp", "tcp", 12}, {"tcp", "tcp", 10}, {"quic", "udp_echo", 12}} {
		g := grid(t, tc.proto, tc.mode, "latency")
		if len(g.Edges) != tc.count || len(g.Primary) != 10 || len(g.Refs) != 4 {
			t.Fatal(tc, len(g.Edges), len(g.Primary))
		}
		r := upEdges(g)
		p := g.Refs[1]
		src, _, _ := g.Resolve(1, p.Links[0], r)
		if tc.proto != "tcp" && src != "BORROWED" {
			t.Fatal(tc, src)
		}
		if tc.count > 10 {
			e := g.Grouped[0]
			r[e.ID] = Sample{Reading: Reading{State: "DOWN"}}
			if !slices.Equal(g.Extras(r), []*Edge{e.Spare}) {
				t.Fatal("spare not scheduled")
			}
			src, _, _ = g.Resolve(1, e.Spare.ID, r)
			if src != "UNSAMPLED" {
				t.Fatal("negative sample reused across ports", src)
			}
		}
	}
}
func TestPagesAndRemap(t *testing.T) {
	var s Snapshot
	for i := 0; i < 251; i++ {
		s.Samples = append(s.Samples, Row{"logicalEdgeId": fmt.Sprint(i % 2), "n": i})
	}
	p, n := s.Page("0", 100)
	if len(p) != 26 || n != 126 || p[0].I("n") != 200 {
		t.Fatal(len(p), n)
	}
	if p, n = s.Page("", 100); len(p) != 100 || n != 251 {
		t.Fatal(len(p), n)
	}
	g := grid(t, "tcp", "tcp", "fifo")
	g.Rule["paths_json"] = "[]"
	g.Rule["selected_path_index"] = 2
	d := g.Definition
	d.Groups = []Hop{{[]int64{3, 2}}, {[]int64{5, 4}}}
	if Remap(g.Definition, d) != 1 {
		t.Fatal("valid selection lost")
	}
}

func TestUnknownDoesNotDiscardCompletedBatch(t *testing.T) {
	for _, policy := range []string{"fifo", "round", "rand"} {
		g := grid(t, "udp", "udp_echo", policy)
		r := upEdges(g)
		for _, width := range []int{2, 3} {
			for position := 0; position < width; position++ {
				v := g.Decision(r, g.Targets[0], 0)
				batch := []Pair{{0, 0}, {1, 0}, {2, 0}}[:width]
				batch[position], batch[0] = batch[0], batch[position]
				v.measure(batch, func(pairs []Pair) []Reading {
					rs := make([]Reading, len(pairs))
					for i, p := range pairs {
						rs[i] = okMS(15)
						if p == v.Current {
							rs[i] = Reading{State: "UNKNOWN"}
						}
					}
					return rs
				})
				decision := Row{"reason": v.Reason(false)}
				snap := v.Render(0, Path{Active: g.Targets[0]}, r, decision, Comparison{})
				n := width
				if v.Coverage {
					n *= len(g.Measure)
				}
				if v.Verified() || v.Winner != v.Current || decision.S("reason") != "KEPT_UNCERTAIN" || decision.I("verifiedPaths") != int64(width) || decision.I("verifiedPairs") != int64(n) || len(snap.Body["checks"].([]Row)) != n || snap.Body["selected"].(Row).S("targetRef") != "T1" || v.Checked[v.Current].State != "UNKNOWN" || !v.Checked[Pair{1, 0}].Up() {
					t.Fatal(policy, width, position, decision, v.Checks())
				}
			}
		}
	}
}
