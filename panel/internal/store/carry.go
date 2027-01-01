package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"
	_ "time/tzdata"
)

// NextBoundary returns the first local billing midnight strictly after at.
// End-of-month clamping is local to that month and never changes the plan.
var Shanghai = func() *time.Location {
	v, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		panic(err)
	}
	return v
}()

func NextBoundary(at, day int64) int64 {
	if day <= 0 || day > 31 {
		return 0
	}
	y, m, _ := time.UnixMilli(at).In(Shanghai).Date()
	for {
		last := time.Date(y, m+1, 0, 0, 0, 0, 0, Shanghai).Day()
		v := time.Date(y, m, min(int(day), last), 0, 0, 0, 0, Shanghai).UnixMilli()
		if v > at {
			return v
		}
		m++
	}
}
func OptionalTime(at int64) any {
	if at == 0 {
		return nil
	}
	return at
}

type frozenRows map[string][]Row

func carry(ctx context.Context, q Queryer, a Acceptance, at int64) (frozenRows, error) {
	state := frozenRows{"v2_origin": {Row{"id": int64(1), "source_version": a.Source, "frozen_at": at, "batch": a.Batch, "plan_digest": a.Digest, "backup_ref": a.Backup, "build_id": BuildID}}}
	for _, part := range [][2]string{{"user", "user"}, {"grant", "user_tunnel"}} {
		kind, table := part[0], part[1]
		rows, err := Rows(ctx, q, "SELECT id,in_flow,out_flow,settled_period,flow_reset_time FROM "+Ident(table))
		if err != nil {
			return nil, err
		}
		for _, v := range rows {
			id, day := v.I("id"), v.I("flow_reset_time")
			next := OptionalTime(NextBoundary(at, day))
			state["billing_balance_state"] = append(state["billing_balance_state"], Row{"subject_kind": kind, "subject_id": id, "period_id": at, "reset_epoch": int64(0), "balance_rev": int64(1), "next_reset_at": next, "planned_limit": nil})
			state["billing_period"] = append(state["billing_period"], Row{"subject_kind": kind, "subject_id": id, "period_id": at, "end_at": next, "original_month": v["settled_period"], "reset_day": day, "basis": "v1-frozen", "in_flow": v.I("in_flow"), "out_flow": v.I("out_flow")})
		}
	}
	for _, part := range [][2]string{{"forward", "forward"}, {"chain", "forward_chain"}} {
		kind, table := part[0], part[1]
		pending := ""
		if kind == "forward" {
			pending = " OR EXISTS (SELECT 1 FROM forward_operation fo WHERE fo.forward_id=r.id)"
		}
		rows, err := Rows(ctx, q, "SELECT r.id,r.status,r.policy_epoch, (EXISTS (SELECT 1 FROM engine_switch s WHERE s.owner_kind=? AND s.owner_id=r.id AND IFNULL(finished_at,0)=0) OR EXISTS (SELECT 1 FROM engine_operation o WHERE o.owner_kind=? AND o.owner_id=r.id AND o.phase NOT IN ('CONFIRMED','ROLLED_BACK','ABORTED','CLEANED','COMPLETED','SUPERSEDED'))"+pending+") AS pending FROM "+table+" r", kind, kind)
		if err != nil {
			return nil, err
		}
		for _, v := range rows {
			intent, reason := "enabled", "legacy"
			switch {
			case v.I("status") == 0:
				intent, reason = "paused", "legacy-paused"
			case v.I("status") != 1 || v.Bool("pending"):
				intent, reason = "pending", "legacy-unverified"
			}
			state["rule_intent"] = append(state["rule_intent"], Row{"owner_kind": kind, "owner_id": v.I("id"), "intent": intent, "reason": reason, "policy_epoch": v.I("policy_epoch"), "scope_ref": nil, "run_mode": "online", "mode_epoch": int64(1), "updated_at": at})
		}
	}
	return state, nil
}
func rowKey(table string, r Row) string {
	var vals []string
	for _, name := range strings.Split(targetShape.primary[table], ",") {
		vals = append(vals, r.S(name))
	}
	return strings.Join(vals, "/")
}
func checkAdded(ctx context.Context, q Queryer, progress int, state frozenRows) error {
	if progress == 0 {
		return nil
	}
	pred := "BINARY source_version<>'unknown' OR legacy_status IS NOT NULL OR migration_batch IS NOT NULL OR BINARY settlement_status NOT IN ('SETTLED','ACTIVE','FROZEN')"
	if state != nil {
		pred = "BINARY source_version<>'1.9.9' OR legacy_status IS NULL OR BINARY legacy_status NOT IN ('ACTIVE','FROZEN','SETTLED') OR BINARY settlement_status<>IF(legacy_status='SETTLED','SETTLED','LEGACY_CLOSED') OR NOT (BINARY migration_batch <=> (SELECT batch FROM v2_origin WHERE id=1))"
	}
	n, err := Scalar(ctx, q, "SELECT COUNT(*) FROM engine_usage_binding WHERE settlement_status IS NULL OR "+pred)
	if err != nil {
		return err
	}
	if n != 0 {
		return errors.New("inconsistent binding origin, previous status or batch")
	}
	shape := prefix(progress)
	if shape.columns["statistics_flow"]["source_version"] != "" {
		// The frozen 1.9.9 table may contain duplicates. Its raw rows must
		// remain untouched, and none may claim a v2 posting slot.
		n, err := Scalar(ctx, q, "SELECT COUNT(*) FROM statistics_flow WHERE source_version IS NOT NULL")
		if err != nil {
			return err
		}
		if n != 0 {
			return errors.New("unexpected v2 hourly statistics during migration")
		}
	}
	for _, t := range shape.tables {
		if sourceShape.columns[t] != nil {
			continue
		}
		records, err := Rows(ctx, q, "SELECT * FROM "+Ident(t))
		if err != nil {
			return err
		}
		if len(records) != len(state[t]) {
			return fmt.Errorf("%s: unexpected initial row count", t)
		}
		expected := map[string]Row{}
		for _, r := range state[t] {
			expected[rowKey(t, r)] = r
		}
		for _, r := range records {
			k := rowKey(t, r)
			if !reflect.DeepEqual(expected[k], r) {
				return fmt.Errorf("%s: invalid initial data for %s", t, k)
			}
		}
	}
	return nil
}
func seed(ctx context.Context, c *sql.Conn, r Record) error {
	tx, err := c.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = checkAdded(ctx, tx, len(steps()), nil); err != nil {
		return err
	}
	v, err := carry(ctx, tx, r.Acceptance, r.Started)
	if err != nil {
		return err
	}
	for _, table := range []string{"v2_origin", "billing_balance_state", "billing_period", "rule_intent"} {
		for _, row := range v[table] {
			if _, err = Insert(ctx, tx, table, row); err != nil {
				return err
			}
		}
	}
	// Only the exact, frozen v1 projection may enter this transaction. Keep
	// both the original status and timestamps. No acknowledgement is advanced.
	if _, err = tx.ExecContext(ctx, `UPDATE engine_usage_binding SET source_version='1.9.9',migration_batch=?,legacy_status=settlement_status,
 settlement_status=IF(settlement_status='SETTLED','SETTLED','LEGACY_CLOSED')
 WHERE source_version='unknown' AND migration_batch IS NULL AND legacy_status IS NULL
 AND settlement_status IN ('ACTIVE','FROZEN','SETTLED')`, r.Batch); err != nil {
		return err
	}
	if err = checkAdded(ctx, tx, len(steps()), v); err != nil {
		return err
	}
	return tx.Commit()
}
