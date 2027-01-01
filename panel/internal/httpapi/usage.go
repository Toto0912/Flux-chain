package httpapi

import (
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"math"
	"sync"
)

// The read model is deliberately separate from billing and authorization.
// Retain one velocity interval for comparison, never a user activity log.
type usageBook struct {
	mu        sync.RWMutex
	bySubject map[[2]int64]reading
}
type velocity struct {
	User, Grant, Restricted float64 // billed bits/s
}
type reading struct {
	wire.AccountSample
	SID               string
	At, Received      int64
	Current, Previous velocity
	Intervals         int
}

const usageFreshMS = 20000

func speed(now, prev uint64, ms int64) float64 {
	if ms <= 0 || now < prev {
		return -1
	}
	return float64(now-prev) * 8000 / float64(ms)
}
func measure(prev reading, sid string, s wire.AccountSample, at, received int64) reading {
	v := reading{AccountSample: s, SID: sid, At: at, Received: received}
	gap := at - prev.At
	if prev.SID == sid && prev.Known && s.Known && gap > 0 && gap <= usageFreshMS {
		v.Intervals = min(2, prev.Intervals+1)
		v.Previous = prev.Current
		v.Current = velocity{User: speed(s.UserCharged, prev.UserCharged, gap), Grant: speed(s.Charged, prev.Charged, gap), Restricted: speed(s.RestrictedCharged, prev.RestrictedCharged, gap)}
	}
	return v
}
func (a *App) observeUsage(i session.Info, p wire.MeterOverview) {
	at := millis()
	if p.At <= 0 || p.At > at+5000 || len(p.Samples) == 0 || len(p.Samples) > wire.UsagePageSize || !a.current(i.NodeID, i.ID) {
		return
	}
	x, _ := a.readings.LoadOrStore(i.NodeID, &usageBook{bySubject: map[[2]int64]reading{}})
	b := x.(*usageBook)
	b.mu.Lock()
	defer b.mu.Unlock()
	if !a.current(i.NodeID, i.ID) {
		return
	}
	for _, s := range p.Samples {
		if s.UserID <= 0 || s.GrantID < 0 {
			continue
		}
		k := [2]int64{s.UserID, s.GrantID}
		r := b.bySubject[k]
		if r.SID == i.ID && r.At >= p.At {
			continue
		}
		b.bySubject[k] = measure(r, i.ID, s, p.At, at)
	}
}
func (a *App) reading(node, user, grant int64) reading {
	x, ok := a.readings.Load(node)
	if !ok {
		return reading{}
	}
	b := x.(*usageBook)
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.bySubject[[2]int64{user, grant}]
}

type horizon struct {
	Cause      string   `json:"cause"`
	Seconds    *float64 `json:"seconds"`
	MaxSeconds *float64 `json:"maxSeconds"`
	Limitation string   `json:"limitation,omitempty"`
	Advice     string   `json:"advice"`
}

func oneDecimal(n float64) *float64 { v := math.Round(max(n, 0)*10) / 10; return &v }

// A deadline is an upper bound, never permission. Only quote a duration
// when all applicable constraints are observed, or one already binds.
func estimate(r reading, at, until int64, bound string, fresh bool) horizon {
	h := horizon{Cause: bound, Advice: "请缩短维护窗口，提前恢复面板连接"}
	best := math.Inf(1)
	if until > 0 {
		best = max(0, float64(until-at)/1000)
		h.MaxSeconds = oneDecimal(best)
	} else {
		h.Limitation = "尚未核实必要节点的授权截止"
	}
	if !fresh || r.At <= 0 || at-r.At > usageFreshMS || at-r.Received > usageFreshMS {
		h.Limitation = "采集数据已过期或节点离线"
	} else if !r.Known {
		h.Limitation = "计量或余额尚未核实"
	} else {
		consider := func(name string, left uint64, bps, previous float64, advice string) {
			seconds := 0.0
			if left > 0 {
				switch {
				case r.Intervals < 2:
					h.Limitation = "还需两个连续采样区间"
					return
				case bps <= 0:
					h.Limitation = "当前计费速率为零或计数不连续"
					return
				case previous <= 0 || max(previous, bps) > 2*min(previous, bps):
					h.Limitation = "近期计费速率波动较大"
					return
				}
				seconds = float64(left) * 8 / bps
			}
			if seconds < best {
				best = seconds
				h.Cause = name
				h.Advice = advice
			}
		}
		if r.UserLimited {
			consider("用户余额", r.UserLeft, r.Current.User, r.Previous.User, "请核对用户余额和其他节点的用量")
		}
		if r.GrantLimited {
			consider("隧道授权余额", r.GrantLeft, r.Current.Grant, r.Previous.Grant, "请核对隧道授权余额")
		}
		if r.UserLimited || r.GrantLimited {
			consider("离线保护额度", r.OfflineLeft, r.Current.Restricted, r.Previous.Restricted, "请等待未确认流量结清，或缩短维护窗口")
		}
	}
	if best == 0 {
		h.Limitation = ""
	}
	if h.Limitation == "" && !math.IsInf(best, 1) {
		h.Seconds = oneDecimal(best)
	} else {
		h.Advice = "请等待节点、下游与计费数据核实后再评估"
	}
	return h
}
