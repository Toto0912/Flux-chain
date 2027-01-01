package route

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

type Comparison struct {
	Hits, Valid int
	Skipped     map[string]int
}

func (t Comparison) With(d Row) Comparison {
	if !d.Bool("control") {
		return t
	}
	if d.Bool("comparisonValid") {
		t.Valid++
		if d.Bool("shortlistHit") {
			t.Hits++
		}
	} else {
		t.Skipped = maps.Clone(t.Skipped)
		if t.Skipped == nil {
			t.Skipped = map[string]int{}
		}
		t.Skipped[d.S("skipReason")]++
	}
	return t
}
func (t Comparison) View() Row {
	if t.Skipped == nil {
		t.Skipped = map[string]int{}
	}
	m := Row{"hits": t.Hits, "valid": t.Valid, "skipped": t.Skipped, "display": "暂无有效对照"}
	if t.Valid > 0 {
		rate := float64(t.Hits) / float64(t.Valid)
		m["hitRate"] = rate
		m["display"] = fmt.Sprintf("%.2f%%", rate*100)
	}
	return m
}

type Snapshot struct {
	Body    Row
	Samples []Row
	State   string
	Stats   Comparison
}

func (s Snapshot) Page(edge string, offset int) ([]Row, int) {
	start := max(0, offset)
	page := make([]Row, 0, 100)
	n := 0
	for _, item := range s.Samples {
		if edge != "" && item.S("logicalEdgeId") != edge {
			continue
		}
		if n >= start && len(page) < 100 {
			page = append(page, item)
		}
		n++
	}
	return page, n
}
func (v *Verification) Render(index int, p Path, results Results, decision Row, prev Comparison) Snapshot {
	data := v.Base(index, p, v, results)
	selected := data["selected"].(Row)
	data["paths"] = v.Refs
	data["checks"] = v.Checks()
	data["conflict"] = v.Conflict
	verified := map[int]bool{}
	for k := range v.Checked {
		verified[k.Path] = true
	}
	decision["verifiedPaths"] = len(verified)
	decision["verifiedPairs"] = len(v.Checked)
	decision["control"] = v.Control
	decision["shortlist"] = v.Shortlist
	decision["totalPaths"] = len(v.Refs)
	decision["baselineEdgeCount"] = len(v.Edges)
	decision["primaryCount"] = len(v.Primary)
	if v.Improvement != nil {
		decision["improvement"] = v.Improvement
	}
	if selected.Bool("pending") {
		decision["reason"] = "PENDING_ACK"
	}
	v.Compare(decision, results)
	data["decision"] = decision
	var edges []Row
	log := map[string]Row{}
	counts := make([][3]int, len(v.Groups)+2)
	all := make([]Row, 0, len(results))
	partial := v.Uncertain
	for _, e := range v.Edges {
		m := log[e.Logical()]
		if m == nil {
			m = Row{"id": e.Logical(), "from": e.From, "to": e.To}
			for _, key := range []string{"expectedCount", "upCount", "downCount", "unknownCount", "measuredUnknownCount", "unsampledCount"} {
				m[key] = 0
			}
			log[e.Logical()] = m
			edges = append(edges, m)
		}
		add := func(k string) { m[k] = m.I(k) + 1 }
		add("expectedCount")
		c := &counts[e.Column]
		c[0]++
		s, ok := results[e.ID]
		if !ok {
			add("unsampledCount")
			add("unknownCount")
			continue
		}
		add(strings.ToLower(s.State) + "Count")
		if s.State == "UNKNOWN" {
			partial = true
			add("measuredUnknownCount")
		}
		if s.Up() {
			c[1]++
		} else if s.State == "DOWN" && e.Scope == "RELAY" {
			c[2]++
		}
		r := Row{"logicalEdgeId": e.Logical(), "edgeId": e.ID, "host": e.Endpoint.Host, "port": e.Endpoint.Port, "transport": e.Transport, "state": s.State, "reused": s.Reused, "sampledAt": s.At, "evidenceScope": e.Scope, "samplingRole": s.Role}
		if s.Phase != "" {
			r["phase"] = s.Phase
		}
		if s.MS != nil {
			r["latencyMs"] = s.MS
		}
		if s.Reason != "" {
			r["reason"] = s.Reason
		}
		if e.Endpoint.Service != "" {
			r["service"] = e.Endpoint.Service
		}
		if e.Shared {
			r["shared"] = true
		}
		if e.Suffix != "" {
			r["suffix"] = e.Suffix
		}
		all = append(all, r)
	}
	for _, m := range edges {
		n, up := m.I("expectedCount"), m.I("upCount")
		m["memberCount"] = n
		m["scheduledCount"] = n - m.I("unsampledCount")
		switch {
		case up == n:
			m["state"] = "UP"
		case up > 0:
			m["state"] = "PARTIAL"
		case m.I("downCount") == n:
			m["state"] = "DOWN"
		default:
			m["state"] = "UNKNOWN"
		}
	}
	var hops []Row
	for j := 1; j <= len(v.Groups); j++ {
		c := counts[j]
		state := "INDETERMINATE"
		if c[1] > 0 {
			state = "SOME_UP"
		} else if c[0] > 0 && c[0] == c[2] && !v.Conflict {
			state = "ALL_DOWN"
		}
		hops = append(hops, Row{"column": j, "inboundStatus": state})
	}
	data["edges"] = edges
	data["hops"] = hops
	data["sampleCount"] = len(all)
	data["samples"] = all
	if len(all) > 200 {
		keep := map[string]bool{}
		// The selected exit may change its business target between snapshots.
		// Preserve all of its target measurements alongside borrowed samples.
		for _, id := range v.Refs[index].Targets {
			keep[id] = true
		}
		if bindings, ok := selected["segmentBindings"].([]Row); ok {
			for _, b := range bindings {
				keep[b.S("sampleEdgeId")] = true
			}
		}
		data["samples"] = slices.DeleteFunc(slices.Clone(all), func(x Row) bool { return !keep[x.S("edgeId")] })
	}
	state := "READY"
	if partial {
		state = "PARTIAL"
	}
	if selected.Bool("pending") {
		state = "PENDING"
	}
	return Snapshot{data, all, state, prev.With(decision)}
}
