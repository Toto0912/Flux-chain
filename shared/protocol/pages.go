package protocol

import (
	"encoding/json"
	"slices"
)

func (w Wallet) Sum() string {
	w.SnapshotID = ""
	return Fingerprint("wallet", w)
}
func (a AdmissionScope) Valid() bool {
	return a.ModeEpoch > 0 && a.Revision > 0 && slices.Contains([]string{"RECONCILING", "READY", "TAKEOVER", "FROZEN"}, a.State)
}
func (a AdmissionScope) Next(b AdmissionScope) error {
	if !b.Valid() || a.ModeEpoch > b.ModeEpoch || a.ModeEpoch == b.ModeEpoch && a.Revision > b.Revision {
		return ErrRestricted
	}
	if a.ModeEpoch == b.ModeEpoch && a.Revision == b.Revision && Fingerprint("gate", a) != Fingerprint("gate", b) {
		return ErrConflict
	}
	return nil
}

// SyncPageCount describes the same three parallel slices used by SplitSync.
// Callers can budget sequential round trips without materializing a second copy.
func SyncPageCount(data SyncAuthority, width int) int {
	if width < 1 {
		return 0
	}
	n := max(1, len(data.Items))
	if w := data.Wallet; w != nil {
		n = max(n, len(w.Cursors), len(w.GrantBalances))
	}
	return 1 + (n-1)/width
}

// SplitSync uses only immutable, materialized values. The first page has
// the account information. Each page carries only its own member cursors.
func SplitSync(data SyncAuthority, width int) ([]SyncAuthority, error) {
	if !data.Site.Valid() || width < 1 || data.Page.SyncRev <= 0 || data.Page.BatchID == "" {
		return nil, ErrInvalid
	}
	if w := data.Wallet; w != nil && (w.Sum() != w.SnapshotID || !w.Valid()) {
		return nil, ErrInvalid
	}
	parts := SyncPageCount(data, width)
	pages := make([]SyncAuthority, parts)
	for i := range pages {
		p := data
		p.Page.Part = i + 1
		p.Page.Parts = parts
		p.Page.Complete = i+1 == parts
		p.Items = slicePart(data.Items, i, width)
		if data.Wallet != nil {
			w := *data.Wallet
			w.Cursors = slicePart(w.Cursors, i, width)
			w.GrantBalances = slicePart(w.GrantBalances, i, width)
			p.Wallet = &w
		}
		pages[i] = p
	}
	return pages, nil
}
func slicePart[T any](s []T, i, width int) []T {
	return s[min(len(s), i*width):min(len(s), (i+1)*width)]
}

type Pages struct {
	first  SyncAuthority
	bytes  int
	hashes map[int]string
}

func (p *Pages) Add(x SyncAuthority) (*SyncAuthority, error) {
	if x.Policy != nil && (!x.Policy.Valid() || x.Page.Parts != 1 || x.Page.SyncRev != x.Policy.Revision || x.Operation != nil || x.Gate != nil || x.Wallet != nil || len(x.Items) != 0) {
		return nil, ErrInvalid
	}
	if !x.Site.Valid() || !x.Page.Valid() || x.Operation != nil && (x.Page.Parts != 1 || x.Gate != nil || len(x.Items) != 0 || x.Wallet != nil || !x.Operation.Valid() || x.Operation.Scope.Object.Site != x.Site) {
		return nil, ErrInvalid
	}
	if p.hashes == nil {
		if x.Page.Part != 1 {
			return nil, ErrReconcile
		}
		p.hashes = map[int]string{}
		p.first = x
		p.first.Items = slices.Clone(x.Items)
		if x.Wallet != nil {
			w := *x.Wallet
			w.Cursors = slices.Clone(w.Cursors)
			w.GrantBalances = slices.Clone(w.GrantBalances)
			p.first.Wallet = &w
		}
	}
	a, b := p.first.Page, x.Page
	if a.BatchID != b.BatchID || a.SyncRev != b.SyncRev || a.Parts != b.Parts || a.Full != b.Full || p.first.Site != x.Site || Fingerprint("gate", p.first.Gate) != Fingerprint("gate", x.Gate) {
		return nil, ErrConflict
	}
	hash := Fingerprint("page", x)
	if old, ok := p.hashes[b.Part]; ok {
		if hash != old {
			return nil, ErrConflict
		}
		return nil, nil
	}
	if b.Part != len(p.hashes)+1 {
		return nil, ErrReconcile
	}
	raw, err := json.Marshal(x)
	if err != nil || len(raw) > CommandLimit || len(raw)+p.bytes > 64<<20 {
		return nil, ErrInvalid
	}
	p.bytes += len(raw)
	if b.Part != 1 {
		f, g := p.first.Wallet, x.Wallet
		if (f == nil) != (g == nil) {
			return nil, ErrConflict
		}
		if f != nil {
			if f.SnapshotID != g.SnapshotID || f.OfflineCapBytes != g.OfflineCapBytes || Fingerprint("account", f.UserBalance) != Fingerprint("account", g.UserBalance) {
				return nil, ErrConflict
			}
			f.Cursors = append(f.Cursors, g.Cursors...)
			f.GrantBalances = append(f.GrantBalances, g.GrantBalances...)
		}
		p.first.Items = append(p.first.Items, x.Items...)
	}
	p.hashes[b.Part] = hash
	if !b.Complete {
		return nil, nil
	}
	w := p.first.Wallet
	if w != nil && (!w.Valid() || w.Sum() != w.SnapshotID) {
		return nil, ErrReconcile
	}
	if w == nil && len(p.first.Items) > 0 {
		return nil, ErrInvalid
	}
	result := p.first
	result.Page = x.Page
	*p = Pages{}
	return &result, nil
}
