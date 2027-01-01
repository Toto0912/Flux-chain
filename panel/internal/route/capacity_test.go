package route

import (
	"fmt"
	"slices"
	"testing"
)

func matrix(t *testing.T, n, hops int, proto, mode, policy string, targets []string, index int) *Graph {
	t.Helper()
	d := Definition{ID: 15, Entry: 1, Port: 41003, Rule: Row{"selected_path_index": index}, Nodes: map[int64]Row{}, Protocol: proto, Mode: mode, Strategy: policy, Targets: targets, Timeout: 2000, Threshold: 12}
	for i := 0; i < hops; i++ {
		var h Hop
		for j := 0; j < n; j++ {
			h.NodeIDs = append(h.NodeIDs, int64(2+n*i+j))
		}
		d.Groups = append(d.Groups, h)
	}
	for _, host := range targets {
		name, _ := Split(host)
		if !slices.Contains(d.Hosts, name) {
			d.Hosts = append(d.Hosts, name)
		}
	}
	used := map[int64]int{}
	for _, id := range d.Members() {
		d.Nodes[id] = Row{"name": fmt.Sprint("node", id), "server_ip": fmt.Sprintf("192.0.2.%d", id)}
	}
	l, err := Allocate(d, func(id int64, _ string, _ int) (int, error) { used[id]++; return 42000 + used[id], nil })
	if err != nil {
		t.Fatal(err)
	}
	g, err := Plan(l)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestGraphCapacity(t *testing.T) {
	for _, shape := range [][4]int{{2, 2, 8, 10}, {4, 3, 40, 148}, {4, 5, 72, 2388}, {5, 3, 60, 280}, {8, 3, 144, 1096}} {
		for _, proto := range []string{"tcp", "quic", "udp"} {
			mode, want := "tcp", shape[2]
			if proto == "quic" {
				want = shape[3]
			}
			if proto == "udp" {
				mode = "udp_stun"
			}
			g := matrix(t, shape[0], shape[1], proto, mode, "fifo", []string{"a.test:80"}, 0)
			log := map[string]bool{}
			for _, edge := range g.Edges {
				log[edge.Logical()] = true
			}
			if len(log) != shape[2] || len(g.Edges) != want {
				t.Errorf("%v %s logical=%d physical=%d", shape, proto, len(log), len(g.Edges))
			}
		}
	}
}

func TestLargeSnapshotKeepsSelectedExits(t *testing.T) {
	for _, policy := range []string{"latency", "fifo", "round", "rand"} {
		g := matrix(t, 12, 2, "tcp", "tcp", policy, []string{"a.test:80", "a.test:81", "b.test:80", "b.test:81"}, 17)
		r := upEdges(g)
		v := g.Decision(r, g.Targets[0], 1)
		s := v.Render(17, g.Paths[17], r, Row{}, Comparison{})
		ref := g.Refs[17]
		expected := append(slices.Clone(ref.Links), ref.Targets...)
		rows := s.Body["samples"].([]Row)
		if s.Body.I("sampleCount") != 204 || len(rows) != 6 {
			t.Errorf("%s count %d, visible %d", policy, s.Body.I("sampleCount"), len(rows))
			continue
		}
		for _, row := range rows {
			i := slices.Index(expected, row.S("edgeId"))
			if i < 0 {
				t.Fatal("unrelated sample", row)
			}
			expected = slices.Delete(expected, i, i+1)
		}
		for _, off := range []int{0, 100, 200} {
			page, total := s.Page("", off)
			if total != 204 || len(page) != min(100, total-off) {
				t.Fatal(off, total, len(page))
			}
		}
	}
}

func TestControlRoundsOn1024Paths(t *testing.T) {
	g := matrix(t, 4, 5, "tcp", "tcp", "fifo", []string{"a.test:80"}, 0)
	for round := 1; round <= 100; round++ {
		r := upEdges(g)
		v := g.Decision(r, g.Targets[0], round)
		seen := map[Pair]bool{}
		v.Verify(func(ps []Pair) []Reading {
			out := make([]Reading, len(ps))
			for i, p := range ps {
				if seen[p] {
					t.Fatal("duplicate verification", p)
				}
				seen[p] = true
				out[i] = okMS(12)
			}
			return out
		})
		want := 3
		if round%10 == 0 {
			want = 1024
		}
		if len(v.Checked) != want || len(seen) != want || v.Winner.Path != 0 || !v.Verified() {
			t.Fatal(round, want, len(v.Checked), v.Winner)
		}
	}
}
