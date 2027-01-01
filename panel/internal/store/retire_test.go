//go:build dbtest && frozen199

package store

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"os"
	"testing"
)

func TestMixedGenerations(t *testing.T) {
	if os.Getenv("FC_DISPOSABLE_DB") != "1" {
		t.Fatal("requires disposable site")
	}
	ctx := context.Background()
	db, e := Open(ctx, settings.Config{Host: "127.0.0.1:3306", User: "fixture", Password: os.Getenv("FC_PASS"), Name: "fresh126", Pool: 4, Zone: Shanghai})
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	err := db.Tx(ctx, func(tx *sql.Tx) error {
		old, e := One(ctx, tx, "SELECT * FROM engine_usage_binding WHERE settlement_status='LEGACY_CLOSED' AND owner_kind='forward' LIMIT 1")
		if e != nil {
			return e
		}
		prev := old.Copy()
		prev["binding_id"] = "before"
		prev["legacy_status"] = "SETTLED"
		prev["settlement_status"] = "SETTLED"
		if _, e = Insert(ctx, tx, "engine_usage_binding", prev); e != nil {
			return e
		}
		r, err := Rows(ctx, tx, "SELECT * FROM engine_resource WHERE binding_id=?", old.S("binding_id"))
		if err != nil || len(r) == 0 {
			return errors.New("expected legacy resources")
		}
		var fresh []Row
		for i, key := range []string{"live", "frozen"} {
			at := old.I("valid_from") + 1000
			b := Row{"source_version": BuildID, "binding_id": key, "node_id": old.I("node_id"), "owner_kind": old.S("owner_kind"), "owner_id": old.I("owner_id"), "valid_from": at, "created_at": at, "updated_at": at}
			for j := 0; j < 2; j++ {
				if e = RegisterBinding(ctx, tx, b); e != nil {
					return e
				}
			}
			if i == 1 {
				if _, e = tx.ExecContext(ctx, "UPDATE engine_usage_binding SET settlement_status='FROZEN' WHERE binding_id=?", key); e != nil {
					return e
				}
			}
			for _, item := range r {
				v := item.Copy()
				v["binding_id"] = key
				v["generation"] = item.I("generation") + int64(i) + 1
				fresh = append(fresh, v)
			}
		}
		for j := 0; j < 2; j++ {
			if e = RetireBindings(ctx, tx, r, false, 1781111111000); e != nil {
				return e
			}
		}
		if e = RetireBindings(ctx, tx, fresh, false, 1781111111000); !errors.Is(e, ErrPendingMeter) {
			return errors.New("closed without end")
		}
		for _, v := range []Row{old, prev, Row{"binding_id": "live", "settlement_status": "ACTIVE"}, Row{"binding_id": "frozen", "settlement_status": "FROZEN"}} {
			b, err := One(ctx, tx, "SELECT b.*,("+PendingBinding+") AS pending FROM engine_usage_binding b WHERE binding_id=?", v.S("binding_id"))
			if err != nil {
				return err
			}
			if b.S("settlement_status") != v.S("settlement_status") || b.Bool("pending") != (b.S("source_version") == BuildID) {
				return errors.New("mixed statuses")
			}
		}
		if _, e = tx.ExecContext(ctx, "UPDATE engine_usage_binding SET source_version='unknown' WHERE binding_id=?", old.S("binding_id")); e != nil {
			return e
		}
		if e = RetireBindings(ctx, tx, r, false, 1781111111000); !errors.Is(e, ErrConflict) {
			return errors.New("unknown origin")
		}
		t.Log("active, frozen, legacy closed, historical settled: no cross-generation writes")
		return sql.ErrTxDone
	})
	if !errors.Is(err, sql.ErrTxDone) {
		t.Fatal(err)
	}
}
