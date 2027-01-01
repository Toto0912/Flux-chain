package route

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
)

// Generate browser inputs with the live endpoint allocator, path verifier and
// response renderer. Normal unit tests assert the contents without writing files.
func TestBrowserSnapshots(t *testing.T) {
	const at int64 = 1797900000000
	for _, tc := range []struct {
		name, protocol, mode string
		current, expected    int
		ms                   float64
	}{
		{"F1", "tls", "tcp", 2, 2, 118.6}, {"F1-B", "tls", "tcp", 2, 3, 124.2}, {"F1-UDP", "udp", "udp_stun", 0, 3, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := Definition{ID: 7, Entry: 1, Port: 7000, Nodes: map[int64]Row{}, Rule: Row{"selected_path_index": tc.current},
				Protocol: tc.protocol, Mode: tc.mode, Strategy: "fifo", Groups: []Hop{{[]int64{2, 3}}, {[]int64{4, 5}}},
				Targets: []string{"T1:443"}, Hosts: []string{"T1"}, Echo: 19302, Timeout: 3000, Threshold: 10}
			for i, label := range []string{"入口 E", "A", "B", "C", "D"} {
				d.Nodes[int64(i+1)] = Row{"name": label, "server_ip": fmt.Sprint("192.0.2.", i+1)}
			}
			serial := 0
			l, err := Allocate(d, func(id int64, _ string, n int) (int, error) {
				if d.Protocol != "udp" {
					return 20000 + int(id), nil
				}
				if n < 0 {
					return 40000 + serial, nil
				}
				serial++
				return 30000 + serial, nil
			})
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
			values := map[string]float64{"E-N2": -1, "N2-N4": 92.1, "N4-T1": 3.1, "N2-N5": 89.6, "N5-T1": 13.2, "E-N3": 12.4, "N3-N4": 96.3, "N3-N5": 90.5}
			results := Results{}
			for _, e := range g.Primary {
				ms, ok := values[e.Logical()]
				if !ok {
					t.Fatal(e.Logical())
				}
				phase := "LOCAL_ACK"
				if e.To == "T1" {
					phase = "TARGET"
				}
				if d.UDP() {
					ms = 1
					if e.Logical() == "E-N3" {
						ms = -1
					}
				}
				r := Reading{State: "UP", MS: Num(ms), At: at}
				if ms < 0 {
					r = Reading{State: "DOWN", Reason: "PROBE_TIMEOUT", At: at}
				}
				results[e.ID] = Sample{Reading: r, Role: "PRIMARY", Phase: phase}
			}
			v := g.Decision(results, "", 1)
			v.Verify(func(pairs []Pair) []Reading {
				out := make([]Reading, len(pairs))
				for j, p := range pairs {
					ms := []float64{-1, -1, 118.6, 124.2}[p.Path]
					if tc.name == "F1-B" && p.Path == 2 {
						ms = -1
					}
					if d.UDP() {
						ms = 30
						if p.Path == 3 {
							ms = 5
						}
					}
					if ms < 0 {
						out[j] = Reading{State: "DOWN", At: at + 1}
					} else {
						out[j] = Reading{State: "UP", MS: Num(ms), At: at + 1}
					}
				}
				return out
			})
			idx := v.Winner.Path
			if !v.Verified() || idx != tc.expected || *v.Checked[v.Winner].MS != tc.ms {
				t.Fatal("bad choice", idx, v.Checked)
			}
			paths := v.Save(idx, "")
			snap := v.Render(idx, paths[idx], results, Row{"reason": v.Reason(idx != tc.current), "prepares": 0, "probes": 0, "extraCount": 0, "segmentBudgetMs": 120000}, Comparison{})
			body := snap.Body
			for k, val := range (Row{"snapshotId": tc.name, "deploymentId": "grid-7", "roundId": tc.name, "finishedAt": at + 2, "startedAt": at, "serverTime": at + 2, "sampledAt": at, "chainId": 7, "state": snap.State, "effectivePlan": "segmented", "warnings": []string{}, "comparisonStats": snap.Stats.View()}) {
				body[k] = val
			}
			sel := body["selected"].(Row)
			if len(snap.Samples) != 8 || len(sel["segmentBindings"].([]Row)) != 3 {
				t.Fatal(body)
			}
			if d.UDP() {
				if sel["segmentBindings"].([]Row)[0].S("source") != "UNSAMPLED" {
					t.Fatal(sel)
				}
			} else if math.Abs(*sel["estimatedMs"].(*float64)-[]float64{0, 0, 111.8, 116.1}[idx]) > 0.00001 {
				t.Fatal(sel)
			}
			b, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			if dir := os.Getenv("FC_FIXTURES"); dir != "" {
				if !filepath.IsAbs(dir) {
					t.Fatal("use an absolute external FC_FIXTURES directory")
				}
				if err = os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(filepath.Join(dir, tc.name+".json"), b, 0600); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
