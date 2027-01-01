package permission

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"sync"
	"time"
)

// One digest per active node/account, scoped to the authenticated session.
// This is an optimization only. A new session, changed terminal set or
// missing proof always sends all cursors. Pending batches stay immutable.
type coverageKey struct{ node, user int64 }
type coverageMark struct {
	site            wire.Site
	session, digest string
	until           time.Time
}
type finalCoverage struct {
	mu    sync.Mutex
	marks map[coverageKey]coverageMark
	sweep time.Time
}

func finalSet(w wire.Wallet) string {
	var finals []wire.Cursor
	for _, c := range w.Cursors {
		if c.Final {
			finals = append(finals, c)
		}
	}
	if len(finals) == 0 {
		return ""
	}
	return wire.Fingerprint("final-coverage", finals)
}
func (f *finalCoverage) observe(site wire.Site, sid string, w wire.Wallet, ack wire.AuthorityReceipt) {
	key := coverageKey{site.NodeID, w.UserBalance.Period.SubjectID}
	if sid == "" || !ack.Complete || ack.Site != site || len(ack.Items) == 0 {
		return
	}
	for _, item := range ack.Items {
		if item.Result != "APPLIED" {
			f.mu.Lock()
			delete(f.marks, key)
			f.mu.Unlock()
			return
		}
	}
	if ack.FinalCoverage == "" || ack.FinalCoverage != w.SnapshotID {
		return
	}
	digest := finalSet(w)
	if digest == "" {
		return
	}
	now := time.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.marks == nil {
		f.marks = make(map[coverageKey]coverageMark)
	}
	if !now.Before(f.sweep) {
		for k, v := range f.marks {
			if !now.Before(v.until) {
				delete(f.marks, k)
			}
		}
		f.sweep = now.Add(30 * time.Minute)
	}
	f.marks[key] = coverageMark{site, sid, digest, now.Add(24 * time.Hour)}
}
func (f *finalCoverage) reduce(site wire.Site, sid string, w *wire.Wallet) {
	if sid == "" {
		return
	}
	f.mu.Lock()
	v, ok := f.marks[coverageKey{site.NodeID, w.UserBalance.Period.SubjectID}]
	f.mu.Unlock()
	if !ok || site != v.site || sid != v.session || !time.Now().Before(v.until) || v.digest != finalSet(*w) {
		return
	}
	live := make([]wire.Cursor, 0)
	for _, c := range w.Cursors {
		if !c.Final {
			live = append(live, c)
		}
	}
	if len(live) == 0 {
		return
	}
	w.Cursors = live
	w.SnapshotID = w.Sum()
}
