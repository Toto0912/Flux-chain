package control

import (
	"context"
	"database/sql"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Window is read under the same site lock for registration, confirmation
// and collection. A proposal is a send barrier, not a terminal receipt.
type Window struct {
	Current                           wire.Manifest
	Commit                            int64
	Pending                           wire.Manifest
	Revision                          int64
	Number, Highest, ProposedRevision int64
	Due, Disputed                     bool
	Rejected                          wire.Boundary
}
type Confirmation struct {
	Manifest wire.Manifest
	Commit   int64
	Highest  int64
	Disputed bool
}
type Proposal struct {
	Manifest wire.Manifest
	Revision int64
}

func DecodeWindow(v store.Row, s wire.Site) (Window, error) {
	w := Window{Revision: v.I("ref_rev")}
	if !siteRow(v, s) || w.Revision <= 0 {
		return w, wire.ErrReconcile
	}
	if t := v.S("confirmed"); t != "" {
		var c Confirmation
		if wire.Strict([]byte(t), &c) != nil || !c.Manifest.Valid() || c.Manifest.Site != s || c.Commit <= 0 || c.Manifest.BatchNo > v.I("batch_no") {
			return w, wire.ErrReconcile
		}
		w.Current = c.Manifest
		w.Commit = c.Commit
		w.Highest = max(c.Highest, w.Current.Through)
		w.Disputed = c.Disputed
	}
	if w.Current.Through != v.I("closed_through") || w.Commit == 0 && v.I("confirm_due") != 0 {
		return w, wire.ErrReconcile
	}
	if t := v.S("pending"); t != "" {
		var p Proposal
		if wire.Strict([]byte(t), &p) != nil || p.Manifest.Site != s || !p.Manifest.Extends(w.Current) || p.Manifest.BatchNo != v.I("batch_no") || p.Revision <= 0 || p.Revision > w.Revision || v.I("confirm_due") != 0 {
			return w, wire.ErrReconcile
		}
		w.Pending = p.Manifest
		w.ProposedRevision = p.Revision
	}
	w.Number = v.I("batch_no")
	w.Due = v.I("confirm_due") != 0
	if t := v.S("rejected"); t != "" {
		if wire.Strict([]byte(t), &w.Rejected) != nil || !w.Rejected.Valid() || w.Rejected.Site != s || w.Rejected.BatchNo <= w.Current.BatchNo || w.Rejected.BatchNo > w.Number || w.Rejected.Previous != w.Current.Digest {
			return w, wire.ErrReconcile
		}
	}
	if max(w.Current.BatchNo, w.Rejected.BatchNo, w.Pending.BatchNo) != w.Number {
		return w, wire.ErrReconcile
	}
	return w, nil
}
func ReadWindow(ctx context.Context, q store.Queryer, s wire.Site, lock bool) (Window, error) {
	v, e := Progress(ctx, q, s, lock)
	if e != nil {
		return Window{}, e
	}
	return DecodeWindow(v, s)
}
func (w Window) Check(s wire.Scope, st wire.Step, at int64) error {
	if !st.Root.Valid() || st.Action == "inspect" || !st.Valid() || st.IntentDigest != wire.IntentID(st.OpID, s) {
		return wire.ErrInvalid
	}
	switch w.Current.Check(s, st, at) {
	case wire.Closed:
		return wire.ErrClosed
	case wire.ReceiptOnly:
		return wire.ErrReconcile
	}
	if w.Pending.Check(s, st, at) != wire.Executable {
		return wire.ErrReconcile
	}
	return nil
}
func (w Window) Covers(x wire.Applied) bool {
	return x.ClosedFor(x.Scope, x.Step) && w.Commit >= x.Closed.Commit && w.Current.BatchNo >= x.Closed.BatchNo && w.Current.Through >= x.Closed.Through && w.Current.Check(x.Scope, x.Step, 0) == wire.Closed &&
		(w.Current.BatchNo > x.Closed.BatchNo || w.Current.Boundary == x.Closed.Boundary && w.Commit == x.Closed.Commit)
}

// A terminal signal is never a stop or a permit. Keep the original
// decision for targeted investigation when there is still a local user.
func NoteClosed(ctx context.Context, tx *sql.Tx, x wire.Applied, at int64, needed bool) (bool, error) {
	if !x.ClosedFor(x.Scope, x.Step) {
		return false, wire.ErrConflict
	}
	s := x.Scope.Object.Site
	w, e := ReadWindow(ctx, tx, s, true)
	if e != nil {
		return false, e
	}
	if w.Covers(x) && !needed {
		return true, nil
	}
	if _, e = tx.ExecContext(ctx, "UPDATE authority_reclaim SET reason='history_check',next_check=0 WHERE site_key=?", s.Key()); e != nil {
		return false, e
	}
	_, e = tx.ExecContext(ctx, "UPDATE resource_step SET state='verify',receipt=?,updated_at=? WHERE site_key=? AND command_id=? AND digest=? AND state='planned'", text(x), at, s.Key(), x.Step.CommandID, x.Step.Digest)
	return false, e
}
