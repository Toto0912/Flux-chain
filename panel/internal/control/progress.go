package control

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
)

// The peer reports its durable state after a challenge on each new
// session. An interrupted commit may legitimately be exactly one pending
// batch ahead. It may never go behind our last confirmation.
func (w Window) Match(site wire.Site, high int64, q wire.ReclaimReceipt) error {
	if q.Site != site || q.Highest < 0 || q.Highest > high || q.Highest < w.Highest || q.Part != 0 || q.PageDigest != "" {
		return wire.ErrConflict
	}
	if q.Rejected != nil {
		b := *q.Rejected
		if !b.Valid() || b.Site != site || b.Previous != w.Current.Digest || q.Difference == "" || len(q.Difference) > 160 || (b != w.Pending.Boundary && b != w.Rejected) {
			return wire.ErrConflict
		}
	} else if q.Difference != "" {
		return wire.ErrConflict
	}
	if c := q.Applied; c != nil {
		if !c.Valid() || c.Site != site || c.Through > q.Highest {
			return wire.ErrConflict
		}
		if c.Boundary == w.Pending.Boundary && c.Commit > w.Commit && q.Rejected == nil && !q.Confirmed {
			return nil
		}
		if c.Boundary != w.Current.Boundary || c.Commit != w.Commit || (!q.Confirmed && !w.Due) {
			return wire.ErrReconcile
		}
	} else if w.Commit != 0 || q.Confirmed {
		return wire.ErrReconcile
	}
	if w.Rejected.BatchNo > 0 && q.Rejected == nil {
		return wire.ErrReconcile
	}
	return nil
}

// CheckPeer also runs inside the read-only backup inspector. Never
// acknowledge a receipt or release an allocator hold from a file.
func CheckPeer(ctx context.Context, tx store.Queryer, counter store.Counter, s wire.Site, q wire.ReclaimReceipt, restoring bool) error {
	if !s.Valid() || counter.Installation != s.InstallationID || q.Result != "PROGRESS" {
		return wire.ErrConflict
	}
	w, e := ReadWindow(ctx, tx, s, false)
	if errors.Is(e, sql.ErrNoRows) {
		if q.Highest != 0 || q.Applied != nil || q.Rejected != nil {
			return wire.ErrReconcile
		}
		if restoring {
			n, err := store.Scalar(ctx, tx, "SELECT COUNT(*) FROM authority_reclaim WHERE node_id=?", s.NodeID)
			if err != nil {
				return err
			}
			if n != 0 {
				return wire.ErrReconcile
			}
		}
		w = Window{}
	} else if e != nil {
		return e
	}
	if restoring {
		n, err := store.Scalar(ctx, tx, `SELECT (SELECT COUNT(*) FROM resource_authority WHERE node_id=? AND purpose<>'retired' AND BINARY instance_id<>?)+(SELECT COUNT(*) FROM meter_stream WHERE node_id=? AND state<>'ended' AND BINARY instance_id<>?)`, s.NodeID, s.InstanceID, s.NodeID, s.InstanceID)
		if err != nil {
			return err
		}
		if n != 0 {
			return wire.ErrReconcile
		}
	}
	return w.Match(s, counter.Last, q)
}
func ValidatePeer(ctx context.Context, db *store.DB, s wire.Site, q wire.ReclaimReceipt) error {
	return verifyProgress(ctx, db, s, q, false)
}
func AdmitPeer(ctx context.Context, db *store.DB, s wire.Site, q wire.ReclaimReceipt) error {
	return verifyProgress(ctx, db, s, q, true)
}
func verifyProgress(ctx context.Context, db *store.DB, s wire.Site, q wire.ReclaimReceipt, live bool) error {
	tx, e := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if e != nil {
		return e
	}
	defer tx.Rollback()
	counter, e := store.Allocation(ctx, tx, false)
	if e != nil {
		return e
	}
	if live && q.Site == s && s.Valid() && counter.Installation == s.InstallationID && q.Result == "PROGRESS" && q.Highest > counter.Last {
		if e = tx.Rollback(); e != nil {
			return e
		}
		if e = store.RecordProgress(ctx, db, s, q.Highest, false); e != nil {
			return e
		}
		return wire.ErrReconcile
	}
	if counter.Restore.Ahead != 0 {
		return wire.ErrReconcile
	}
	pending := slices.Contains(counter.Restore.Await, s.NodeID)
	if e = CheckPeer(ctx, tx, counter, s, q, pending); e != nil {
		return e
	}
	if e = tx.Commit(); e != nil {
		return e
	}
	if pending && live {
		return store.RecordProgress(ctx, db, s, q.Highest, true)
	}
	return nil
}
