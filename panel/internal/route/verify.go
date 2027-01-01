package route

import (
	"cmp"
	"slices"
	"sort"
)

type Pair struct {
	Path   int `json:"path"`
	Target int `json:"target"`
}
type Verification struct {
	*Graph
	Current, Winner                                           Pair
	Pairs, Coverage, Control, HasCurrent, Conflict, Uncertain bool
	Improvement                                               *float64
	Shortlist                                                 []Pair
	Checked, Estimated                                        map[Pair]Reading
	shared, checkPort                                         map[int]bool
}

func Num(n float64) *float64 { return &n }
func plus(a, b Reading) Reading {
	if a.State == "DOWN" || b.State == "DOWN" {
		return Reading{State: "DOWN"}
	}
	if !a.Up() || !b.Up() {
		return Reading{State: "UNKNOWN"}
	}
	return Reading{State: "UP", MS: Num(*a.MS + *b.MS)}
}
func (g *Graph) Decision(results Results, active string, round int) *Verification {
	target := g.Column(active)
	now := Pair{g.Selected(), max(0, target)}
	pairs := g.Multi() && g.Strategy == "latency" && g.Mode != "udp_stun"
	v := &Verification{Graph: g, Current: now, Winner: now, Pairs: pairs, HasCurrent: !pairs || target >= 0,
		Coverage: g.Multi() && g.Mode != "udp_stun" && (g.Strategy == "round" || g.Strategy == "rand"),
		Control:  round > 0 && round%10 == 0, Checked: map[Pair]Reading{}, Estimated: map[Pair]Reading{},
		shared: map[int]bool{}, checkPort: map[int]bool{}, Shortlist: []Pair{}}
	for i, p := range g.Refs {
		prefix := Reading{State: "UP", MS: Num(0)}
		for _, id := range p.Links {
			source, _, sample := g.Resolve(i, id, results)
			if g.ByID[id].Shared {
				v.shared[i] = true
				if source == "UNSAMPLED" {
					v.checkPort[i] = true
				}
			}
			prefix = plus(prefix, sample.Reading)
		}
		for j, id := range p.Targets {
			v.Estimated[Pair{i, j}] = plus(prefix, results[id].Reading)
		}
	}
	return v
}

func (v *Verification) reach(m map[Pair]Reading, i int) int {
	total := 0
	for t := range v.Measure {
		if m[Pair{i, t}].Up() {
			total++
		}
	}
	return total
}

// Only compare latency over columns reachable from every finalist. Missing
// destinations cannot make a path appear faster.
func (v *Verification) means(m map[Pair]Reading, paths []int) map[int]float64 {
	totals := map[int]float64{}
	n := 0
cols:
	for t := range v.Measure {
		for _, i := range paths {
			if !m[Pair{i, t}].Up() {
				continue cols
			}
		}
		n++
		for _, i := range paths {
			totals[i] += *m[Pair{i, t}].MS
		}
	}
	for i, x := range totals {
		totals[i] = x / float64(n)
	}
	return totals
}
func (v *Verification) order(col int) []Pair {
	choices := []Pair{}
	for i := range v.Paths {
		if v.Pairs {
			for j := range v.Measure {
				choices = append(choices, Pair{i, j})
			}
		} else {
			choices = append(choices, Pair{i, col})
		}
	}
	ranks := map[Pair]int{}
	score := map[Pair]float64{}
	if v.Coverage {
		bins := map[int][]int{}
		for i := range v.Paths {
			n := v.reach(v.Estimated, i)
			bins[n] = append(bins[n], i)
			ranks[Pair{i, col}] = -n
		}
		for _, paths := range bins {
			for i, x := range v.means(v.Estimated, paths) {
				score[Pair{i, col}] = x
			}
		}
	} else {
		for p, r := range v.Estimated {
			if r.Up() {
				score[p] = *r.MS
			} else if r.State == "DOWN" {
				ranks[p] = 2
			} else {
				ranks[p] = 1
			}
		}
	}
	slices.SortStableFunc(choices, func(a, b Pair) int {
		if n := cmp.Compare(ranks[a], ranks[b]); n != 0 {
			return n
		}
		if n := cmp.Compare(score[a], score[b]); n != 0 {
			return n
		}
		if a.Path == v.Current.Path && a.Path != b.Path {
			return -1
		}
		if b.Path == v.Current.Path && a.Path != b.Path {
			return 1
		}
		return 0
	})
	return choices
}
func (v *Verification) fastest(inc Pair) {
	best := inc
	var win *float64
	for i := range v.Paths {
		for j := range v.Measure {
			p := Pair{i, j}
			r := v.Checked[p]
			if !r.Up() {
				continue
			}
			if win == nil || *r.MS < *win || *r.MS == *win && i == v.Current.Path && best.Path != i {
				best = p
				win = r.MS
			}
		}
	}
	if win == nil {
		return
	}
	if r := v.Checked[inc]; v.HasCurrent && r.Up() {
		v.Improvement = Num(*r.MS - *win)
		if *v.Improvement <= float64(v.Threshold) {
			best = inc
		}
	}
	v.Winner = best
}
func (v *Verification) byCoverage() {
	bestReach := 0
	var finalists []int
	for i := range v.Paths {
		n := v.reach(v.Checked, i)
		if n > bestReach {
			bestReach = n
			finalists = nil
		}
		if n == bestReach && n > 0 {
			finalists = append(finalists, i)
		}
	}
	if len(finalists) == 0 {
		return
	}
	actual := v.Current.Path
	selected := finalists[0]
	same := slices.Contains(finalists, actual)
	if same {
		selected = actual
	}
	means := v.means(v.Checked, finalists)
	for _, i := range finalists {
		if means[i] < means[selected] {
			selected = i
		}
	}
	if same {
		v.Improvement = Num(means[actual] - means[selected])
		if *v.Improvement <= float64(v.Threshold) {
			selected = actual
		}
	}
	for j := range v.Measure {
		if v.Checked[Pair{selected, j}].Up() {
			v.Winner = Pair{selected, j}
			return
		}
	}
}

type Batch func([]Pair) []Reading

func (v *Verification) measure(batch []Pair, check Batch) bool {
	work := make([]Pair, 0, len(batch))
	for _, p := range batch {
		if v.Coverage {
			for t := range v.Measure {
				work = append(work, Pair{p.Path, t})
			}
		} else {
			work = append(work, p)
		}
	}
	readings := check(work)
	if len(readings) != len(work) {
		v.Uncertain = true
		return false
	}
	full := false
	for i, p := range work {
		r := readings[i]
		// A batch is already complete. A missing answer vetoes a switch,
		// but never erases the other measurements in the same batch.
		v.Checked[p] = r
		if !r.Up() && r.State != "DOWN" {
			v.Uncertain = true
			continue
		}
		if r.Up() && v.Estimated[p].State == "DOWN" {
			v.Conflict = true
		}
		if !r.Up() && (v.Coverage || v.shared[p.Path] && v.Estimated[p].Up()) {
			full = true
		}
	}
	return full || v.Conflict
}
func (v *Verification) Verified() bool { return !v.Uncertain && v.Checked[v.Winner].Up() }
func (v *Verification) Verify(check Batch) {
	width := len(v.Measure)
	if v.Coverage || v.Pairs {
		width = 1
	}
	for t := 0; t < width; t++ {
		inc := Pair{v.Current.Path, t}
		if v.Pairs {
			inc = v.Current
		}
		batch := []Pair{inc}
		var rest []Pair
		slots := 2
		for _, p := range v.order(t) {
			if p == inc {
				continue
			}
			if slots > 0 && (v.Estimated[p].Up() || v.Coverage && v.reach(v.Estimated, p.Path) > 0) {
				v.Shortlist = append(v.Shortlist, p)
				batch = append(batch, p)
				slots--
			} else if v.Control || v.checkPort[p.Path] {
				batch = append(batch, p)
			} else {
				rest = append(rest, p)
			}
		}
		// If a shared measurement proves misleading, check related
		// ports before unrelated paths when only part of the budget remains.
		related := map[string]bool{}
		for _, p := range batch {
			for _, id := range v.Refs[p.Path].Links {
				e := v.ByID[id]
				if e.Shared {
					if e.Primary != nil {
						id = e.Primary.ID
					}
					related[id] = true
				}
			}
		}
		if len(related) > 0 {
			rank := func(p Pair) int {
				for _, id := range v.Refs[p.Path].Links {
					if primary := v.ByID[id].Primary; primary != nil {
						id = primary.ID
					}
					if related[id] {
						return 0
					}
				}
				return 1
			}
			slices.SortStableFunc(rest, func(a, b Pair) int { return rank(a) - rank(b) })
		}
		up := func() bool {
			for p, r := range v.Checked {
				if (v.Coverage || v.Pairs || p.Target == t) && r.Up() {
					return true
				}
			}
			return false
		}
		full := v.measure(batch, check)
		for !v.Uncertain && len(rest) > 0 && (full || !up()) {
			n := len(rest)
			if !full {
				n = min(2, n)
			}
			full = v.measure(rest[:n], check) || full
			rest = rest[n:]
		}
		if v.Uncertain {
			return
		}
		if !up() {
			continue
		}
		if v.Conflict && v.HasCurrent {
			for j := range v.Measure {
				p := Pair{v.Current.Path, j}
				if (v.Coverage || p == inc) && v.Checked[p].Up() && v.Estimated[p].State == "DOWN" {
					v.Winner = p
					return
				}
			}
		}
		if v.Coverage {
			v.byCoverage()
		} else {
			v.fastest(inc)
		}
		return
	}
}
func (v *Verification) Checks() []Row {
	keys := make([]Pair, 0, len(v.Checked))
	for p := range v.Checked {
		keys = append(keys, p)
	}
	sort.Slice(keys, func(i, j int) bool {
		return keys[i].Path < keys[j].Path || keys[i].Path == keys[j].Path && keys[i].Target < keys[j].Target
	})
	out := make([]Row, 0, len(keys))
	for _, k := range keys {
		out = append(out, Row{"path": k.Path, "target": k.Target, "reading": v.Checked[k]})
	}
	return out
}
