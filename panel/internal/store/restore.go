package store

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// The fence exists only on an explicitly restored database or after an
// authenticated peer proves the allocator is behind. Ordinary disconnects
// and restarts do not create a dependency on every participant.
type RestoreFence struct {
	Await []int64 `json:"await,omitempty"`
	Ahead int64   `json:"ahead,omitempty"`
}

func (r RestoreFence) Held() bool { return len(r.Await) != 0 || r.Ahead > 0 }

var ErrRestoring = errors.New("面板备份的授权进度待核实，暂不能分配新编号")

func BackupNodes(ctx context.Context, q Queryer) ([]int64, error) {
	rows, e := Rows(ctx, q, `SELECT id FROM node WHERE version=? OR id IN
 (SELECT node_id FROM resource_authority WHERE purpose<>'retired' UNION SELECT node_id FROM meter_stream WHERE state<>'ended' UNION SELECT node_id FROM authority_reclaim) ORDER BY id`, BuildID)
	if e != nil {
		return nil, e
	}
	var ids []int64
	for _, r := range rows {
		ids = append(ids, r.I("id"))
	}
	return ids, nil
}

// Before starting any scheduler, persist the proof still needed. Retrying
// after a crash may require another handshake, but cannot weaken the fence.
func ArmRestore(ctx context.Context, db *DB, installation string) error {
	return db.Tx(ctx, func(tx *sql.Tx) error {
		c, e := readCounter(ctx, tx, true)
		if e != nil {
			return e
		}
		if c.Installation != installation || c.Restore.Ahead != 0 {
			return wire.ErrReconcile
		}
		ids, e := BackupNodes(ctx, tx)
		if e != nil {
			return e
		}
		if len(c.Restore.Await) > 0 {
			for _, id := range c.Restore.Await {
				if !slices.Contains(ids, id) {
					return wire.ErrReconcile
				}
			}
		}
		if slices.Equal(c.Restore.Await, ids) {
			return nil
		}
		c.Restore.Await = ids
		return c.Save(ctx, tx)
	})
}

// Called only from a live authenticated handshake. An observation above
// our high water mark is evidence, never authority to fast-forward or to
// clear the hold with a later (older) node image.
func RecordProgress(ctx context.Context, db *DB, s wire.Site, seen int64, matched bool) error {
	return db.Tx(ctx, func(tx *sql.Tx) error {
		c, e := readCounter(ctx, tx, true)
		if e != nil {
			return e
		}
		if c.Installation != s.InstallationID {
			return wire.ErrConflict
		}
		if seen > c.Last && seen > c.Restore.Ahead {
			c.Restore.Ahead = seen
			return c.Save(ctx, tx)
		}
		if !matched || c.Restore.Ahead != 0 {
			return wire.ErrReconcile
		}
		i := slices.Index(c.Restore.Await, s.NodeID)
		if i < 0 {
			return nil
		}
		c.Restore.Await = slices.Delete(c.Restore.Await, i, i+1)
		if len(c.Restore.Await) == 0 {
			c.Restore.Await = nil
		}
		return c.Save(ctx, tx)
	})
}
