package route

import (
	"fmt"
	"slices"
)

// BusinessTarget maps an echo column back to a business endpoint. The echo
// service is shared by all ports of a host; keep the chosen port on a tie.
func (g *Graph) BusinessTarget(col int, prev string) string {
	if col < 0 || col >= len(g.Measure) || g.Mode == "udp_stun" {
		return ""
	}
	if g.Target(prev) >= 0 && g.Column(prev) == col {
		return prev
	}
	for _, t := range g.Targets {
		if g.Column(t) == col {
			return t
		}
	}
	return ""
}
func (v *Verification) Outcome() (index int, target string, change bool) {
	index = v.Current.Path
	p := v.Paths[index]
	target = p.Active
	if !v.Verified() {
		return
	}
	index = v.Winner.Path
	if v.Pairs {
		target = v.BusinessTarget(v.Winner.Target, target)
	}
	return index, target, index != v.Current.Path || target != p.Active || p.PathPending || p.PairPending
}
func (v *Verification) Save(index int, target string) []Path {
	paths := slices.Clone(v.Paths)
	for i, p := range paths {
		next := Path{Name: p.Name, Hops: p.Hops}
		n := 0
		for t, addr := range v.Measure {
			r, ok := v.Checked[Pair{i, t}]
			if !ok {
				continue
			}
			next.Verified = true
			next.Last = max(next.Last, r.At)
			if v.Pairs || v.Coverage {
				item := Row{"target": addr, "latencyMs": r.MS, "state": r.State}
				if !r.Up() {
					item["error"] = "整链验证失败"
				}
				next.Samples = append(next.Samples, item)
			} else if v.Mode != "udp_stun" {
				next.ProbeTarget = addr
			}
			if !r.Up() {
				continue
			}
			next.Available = true
			n++
			switch {
			case next.Latency == nil:
				next.Latency = Num(*r.MS)
			case v.Coverage:
				*next.Latency += *r.MS
			case *r.MS < *next.Latency:
				*next.Latency = *r.MS
			}
		}
		if v.Coverage && n > 0 {
			*next.Latency /= float64(n)
		}
		if !next.Verified {
			next.Error = "本轮未验证"
		} else if !next.Available {
			next.Error = "整链验证失败"
		}
		if i == index && v.Pairs && target != "" {
			next.Active = target
			next.ActiveMS = v.Checked[Pair{i, v.Column(target)}].MS
		}
		paths[i] = next
	}
	return paths
}

func (g *Graph) Selection(index int, p Path, v *Verification, results Results) Row {
	ref := g.Refs[index]
	col := g.Column(p.Active)
	if col < 0 {
		col = g.Column(p.ProbeTarget)
	}
	if col < 0 && v != nil && index == v.Winner.Path {
		col = v.Winner.Target
	}
	if col < 0 {
		for _, sample := range p.Samples {
			if sample["latencyMs"] != nil {
				col = g.Column(sample.S("target"))
				if col >= 0 {
					break
				}
			}
		}
	}
	k := Pair{index, max(col, 0)}
	ids := ref.Edges(k.Target)
	pending := p.PathPending || p.PairPending
	selected := Row{"pathIndex": index, "pathName": ref.Name, "targetRef": fmt.Sprint("T", k.Target+1), "pending": pending, "edgeIds": ids}
	if p.Active != "" {
		selected["activeTarget"] = p.Active
	}
	if pending {
		return selected
	}
	if v == nil {
		if !g.NFT && p.Last > 0 && p.Verified {
			selected["verifiedAt"] = p.Last
			selected["state"] = "DOWN"
			ms := p.ActiveMS
			if ms == nil && len(p.Samples) == 0 {
				ms = p.Latency
			}
			if ms != nil {
				selected["measuredMs"] = ms
				selected["state"] = "UP"
			}
			for _, s := range p.Samples {
				if s.S("target") == g.Measure[k.Target] {
					selected["measuredMs"] = s["latencyMs"]
					selected["state"] = s.S("state")
				}
			}
		}
		return selected
	}
	selected["estimatedMs"] = v.Estimated[k].MS
	if r, ok := v.Checked[k]; ok {
		selected["measuredMs"] = r.MS
		selected["state"] = r.State
		selected["verifiedAt"] = r.At
	}
	bindings := make([]Row, 0, len(ids))
	var borrowed []string
	for _, id := range ids {
		e := g.ByID[id]
		source, other, sample := g.Resolve(index, id, results)
		b := Row{"edgeId": id, "logicalEdgeId": e.Logical(), "source": source, "pathPort": g.PathPort(index, e)}
		if other != nil {
			b["sampleEdgeId"] = other.ID
			b["samplePort"] = other.Endpoint.Port
			b["latencyMs"] = sample.MS
			if source == "BORROWED" {
				borrowed = append(borrowed, id)
			}
		}
		bindings = append(bindings, b)
	}
	selected["segmentBindings"] = bindings
	if len(borrowed) > 0 {
		selected["borrowedEdgeIds"] = borrowed
	}
	return selected
}
func (g *Graph) Base(index int, p Path, v *Verification, results Results) Row {
	var nodes []string
	for _, id := range g.Refs[index].Links {
		nodes = append(nodes, g.ByID[id].To)
	}
	return Row{"protocol": g.Protocol, "probeMode": g.Mode, "strategy": g.Strategy, "vertices": g.Vertices, "targets": g.Measure, "business": g.Targets, "selected": g.Selection(index, p, v, results), "confirmedNodes": nodes}
}

func (v *Verification) Reason(switched bool) string {
	switch {
	case v.Uncertain:
		return "KEPT_UNCERTAIN"
	case !v.Verified():
		return "NO_VERIFIED_PATH"
	case !switched:
		return "KEPT_THRESHOLD"
	case v.Improvement != nil || !v.HasCurrent:
		return "SWITCHED_LATENCY"
	case v.Coverage:
		return "SWITCHED_COVERAGE"
	default:
		return "SWITCHED_FAILURE"
	}
}
func (v *Verification) Compare(decision Row, results Results) {
	if !v.Control {
		return
	}
	skip := ""
	for _, e := range v.Edges {
		if s, ok := results[e.ID]; ok {
			if s.State == "UNKNOWN" && skip == "" {
				skip = "UNKNOWN"
			}
			if s.Reason == "BUSY" {
				skip = "BUSY"
			}
			if s.Reason == "ROUND_BUDGET" {
				skip = "BUDGET"
				break
			}
		}
	}
	if v.Uncertain && skip == "" {
		skip = "UNKNOWN"
	}
	if v.Conflict {
		skip = "CONFLICT"
	}
	if skip == "" && (!v.Verified() || len(v.Checked) != len(v.Refs)*len(v.Measure)) {
		skip = "INCOMPLETE"
	}
	if decision.S("reason") == "PENDING_ACK" {
		skip = "PENDING_ACK"
	}
	decision["comparisonValid"] = skip == ""
	if skip != "" {
		decision["skipReason"] = skip
		return
	}
	first := v.Current
	if !v.Pairs {
		first.Target = v.Winner.Target
	}
	best := v.Checked[first].MS
	hit := first == v.Winner
	for _, p := range v.Shortlist {
		if v.Coverage {
			p.Target = v.Winner.Target
		}
		if !v.Pairs && p.Target != v.Winner.Target {
			continue
		}
		hit = hit || p == v.Winner
		if x := v.Checked[p]; x.Up() && (best == nil || *x.MS < *best) {
			best = x.MS
		}
	}
	decision["shortlistHit"] = hit
	if !hit && !v.Coverage && best != nil {
		decision["missCostMs"] = *best - *v.Checked[v.Winner].MS
	}
}
