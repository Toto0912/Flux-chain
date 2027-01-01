package store

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"

	"github.com/go-sql-driver/mysql"
)

// Preserve deleted IDs while a late receipt can still arrive. InnoDB 5.7
// can otherwise allocate the previous maximum again after a restart.
func InsertRule(ctx context.Context, tx *sql.Tx, table string, r Row, at int64) (int64, error) {
	id, e := StageRule(ctx, tx, table, r, at)
	if e != nil {
		return 0, e
	}
	c, e := Allocation(ctx, tx, true)
	if e != nil {
		return 0, e
	}
	if table == "forward" {
		c.Forward = max(c.Forward, id)
	} else {
		c.Chain = max(c.Chain, id)
	}
	return id, c.Save(ctx, tx)
}

// StageRule reserves an ID without holding the allocator during compilation.
// The same transaction must advance the matching floor during registration.
func StageRule(ctx context.Context, tx *sql.Tx, table string, r Row, at int64) (int64, error) {
	kind := "forward"
	if table == "forward_chain" {
		kind = "chain"
	} else if table != "forward" {
		return 0, ErrConflict
	}
	counter, e := Allocation(ctx, tx, false)
	if e != nil {
		return 0, e
	}
	high := counter.Forward
	if kind == "chain" {
		high = counter.Chain
	}
	id, e := InsertAbove(ctx, tx, table, r, high)
	if e != nil {
		return 0, e
	}
	_, e = Insert(ctx, tx, "rule_intent", Row{"owner_kind": kind, "owner_id": id, "intent": "pending", "reason": "creating", "policy_epoch": r.I("policy_epoch"), "updated_at": at})
	return id, e
}

// The AUTO_INCREMENT counter of MySQL 5.7 may regress after a restart.
// INSERT the chosen primary key directly. Updating it after INSERT leaves
// the counter behind. Avoid taking the global operation lock while staging.
func InsertAbove(ctx context.Context, tx *sql.Tx, table string, row Row, floor int64) (int64, error) {
	values := row.Copy()
	for attempts := 0; attempts < 5; attempts++ {
		last, err := Scalar(ctx, tx, "SELECT COALESCE(MAX(id),0) FROM "+Ident(table))
		if err != nil {
			return 0, err
		}
		floor = max(floor, last)
		if floor == math.MaxInt64 {
			return 0, ErrConflict
		}
		floor++
		values["id"] = floor
		_, err = Insert(ctx, tx, table, values)
		if err == nil {
			return floor, nil
		}
		var dup *mysql.MySQLError
		if !errors.As(err, &dup) || dup.Number != 1062 || !strings.HasSuffix(dup.Message, "'PRIMARY'") {
			return 0, err
		}
	}
	return 0, ErrConflict
}
