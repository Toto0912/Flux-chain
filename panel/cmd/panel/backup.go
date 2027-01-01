package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	history "github.com/Toto0912/Flux-chain/panel/internal/control"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Verify only the isolated restoration. Do not turn the backup inspector into
// another login path, migration command or way to mark a receipt acknowledged.
func checkBackup(ctx context.Context, db *store.DB, cfg settings.Config, input io.Reader) error {
	tag, e := os.ReadFile(filepath.Join(cfg.StateDir, "backup.id"))
	if e != nil || !regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}$").Match(tag) {
		return errors.New("缺少面板备份编号，请使用成套资料中的 panel_state")
	}
	w, e := store.Exclusive(ctx, db)
	if e != nil {
		return e
	}
	defer w.Close()
	tx, e := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if e != nil {
		return e
	}
	defer tx.Rollback()
	schema, e := store.CheckSchema(ctx, tx)
	if e != nil || len(schema.Blocked) != 0 || schema.Source != "active" {
		return errors.New("请核实还原库的版本与结构")
	}
	installation, e := cutover.Restored(ctx, tx, cfg, w)
	if e != nil {
		return e
	}
	if e = store.CheckAllocator(ctx, tx, installation); e != nil {
		return e
	}
	counter, e := store.Allocation(ctx, tx, false)
	if e != nil {
		return e
	}
	if counter.Restore.Held() {
		return store.ErrRestoring
	}
	expected, e := store.BackupNodes(ctx, tx)
	if e != nil {
		return e
	}
	need := map[int64]bool{}
	for _, id := range expected {
		need[id] = true
	}
	permanentGaps, e := checkRetiredMeters(ctx, tx, installation, need)
	if e != nil {
		return e
	}
	reader := json.NewDecoder(input)
	reader.DisallowUnknownFields()
	checked := 0
	for {
		var v handoff.Backup
		e = reader.Decode(&v)
		if e == io.EOF {
			break
		}
		if e != nil {
			return fmt.Errorf("第 %d 份节点索引格式不正确", checked+1)
		}
		id := v.Site.NodeID
		if !need[id] {
			return fmt.Errorf("节点 #%d 不属于本次备份或重复提交", id)
		}
		if v.Set != string(tag) || v.Site.InstallationID != installation || !v.Site.Valid() || v.Run < 1 || v.StoppedAt <= 0 || v.Version < 1 || !handoff.Digest(v.Kernel) || !handoff.Digest(v.Snapshot) || !handoff.Digest(v.Ledger) {
			return fmt.Errorf("节点 #%d 的备份编号、安装身份或停机记录不符", id)
		}
		if err := history.CheckPeer(ctx, tx, counter, v.Site, v.Progress, true); err != nil {
			return fmt.Errorf("节点 #%d 的授权序号、回收边界或实例不匹配，请核实同批登记和回执", id)
		}
		if err := checkNode(ctx, tx, v); err != nil {
			return fmt.Errorf("节点 #%d 的资料待复核，%w", id, err)
		}
		checked++
		delete(need, id)
	}
	if len(need) > 0 {
		ids := []int64{}
		for id := range need {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		return fmt.Errorf("缺少节点 %v 的 positions.json", ids)
	}
	if e = w.Check(ctx); e != nil {
		return e
	}
	if permanentGaps > 0 {
		fmt.Printf("已退役节点仍有 %d 条已核实的永久计量缺口，物理资源已释放，账务限制继续保留。\n", permanentGaps)
	}
	fmt.Printf("备份 %s 的安装身份、实例、授权与计量位置已核对，共 %d 个节点。仍须保持隔离并逐机在线核实。\n", tag, checked)
	return nil
}

func checkNode(ctx context.Context, q store.Queryer, v handoff.Backup) error {
	id := v.Site.NodeID
	rows, e := store.Rows(ctx, q, "SELECT * FROM resource_authority WHERE node_id=? ORDER BY scope_key", id)
	if e != nil {
		return e
	}
	for _, row := range rows {
		key := row.S("scope_key")
		p, ok := v.Resources[key]
		delete(v.Resources, key)
		if row.S("purpose") == "retired" {
			continue
		}
		if row.S("instance_id") != v.Site.InstanceID {
			return fmt.Errorf("资源 %s 的实例不匹配", key)
		}
		if !ok && row.I("applied_until") == 0 {
			continue
		}
		goal, e := permission.Decode(row)
		if e != nil || !matchesPermit(row, p, goal.Scope) {
			return fmt.Errorf("资源 %s 的发布、限制或授权版本不匹配", key)
		}
	}
	for k, p := range v.Resources {
		if !p.Stopped {
			return fmt.Errorf("资源 %s 缺少面板记录", k)
		}
	}
	positions := map[string]handoff.StreamPosition{}
	for _, x := range v.Streams {
		k := x.Stream.Key()
		if _, found := positions[k]; found || x.Stream.Site != v.Site || !x.Stream.Valid() {
			return fmt.Errorf("计量流 %s 的实例、代次不符或重复", k)
		}
		positions[k] = x
	}
	rows, e = store.Rows(ctx, q, "SELECT * FROM meter_stream WHERE node_id=? ORDER BY stream_key", id)
	if e != nil {
		return e
	}
	pending := 0
	for _, row := range rows {
		key := row.S("stream_key")
		x, ok := positions[key]
		delete(positions, key)
		// A retired stream can be absent from the node. Its panel-side
		// stop and adjacent receipt must still be recoverable.
		m, cursor, original, err := backupTail(ctx, q, row, v.Site.InstallationID)
		if err != nil {
			return err
		}
		if !ok && cursor.Final {
			continue
		}
		if !ok || x.Identity != wire.Fingerprint("backup-meter", m) {
			return fmt.Errorf("计量流 %s 缺少对应的原件或身份不符", key)
		}
		if !matchesCursor(x, cursor) || original != nil && (x.Sent == nil || *x.Sent != *original) {
			return fmt.Errorf("计量流 %s 的游标、原始累计或待发原包不连续", key)
		}
		if row.S("gap") != "" || x.Gap {
			return fmt.Errorf("计量流 %s 存在缺口，保留原件并单独核实", key)
		}
		if x.Sent != nil || x.Pending != 0 || x.Ended && !cursor.Final {
			pending++
		}
	}
	for k := range positions {
		return fmt.Errorf("计量流 %s 缺少面板记录", k)
	}
	fmt.Printf("节点 #%d，共 %d 条计量流，%d 条需按原包核对补报。\n", id, len(v.Streams), pending)
	return nil
}

// The node list cannot cover deleted hosts. Inspect all remaining meters in
// bounded pages in this snapshot, including streams without a terminal packet.
func checkRetiredMeters(ctx context.Context, tx *sql.Tx, installation string, listed map[int64]bool) (int, error) {
	const pageSize = 64
	after, gaps := "", 0
	for {
		rows, err := store.Rows(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key>? ORDER BY stream_key LIMIT ?", after, pageSize)
		if err != nil {
			return 0, err
		}
		for _, s := range rows {
			id := s.I("node_id")
			if listed[id] {
				continue // checkNode still requires the original index.
			}
			m, c, _, err := backupTail(ctx, tx, s, installation)
			if err != nil {
				return 0, fmt.Errorf("已退役节点 #%d 的资料待复核，%w", id, err)
			}
			if c.Final {
				continue
			}
			if s.S("state") != "gap" {
				return 0, fmt.Errorf("节点 #%d 的计量流 %s 尚未结束，缺少对应节点登记和索引，请核实原件", id, s.S("stream_key"))
			}
			if err = billing.AuditRetiredGap(ctx, tx, s, m, c); err != nil {
				return 0, fmt.Errorf("已退役节点 #%d 的计量流 %s 待复核，%w", id, s.S("stream_key"), err)
			}
			gaps++
		}
		if len(rows) < pageSize {
			return gaps, nil
		}
		after = rows[len(rows)-1].S("stream_key")
	}
}

func backupTail(ctx context.Context, q store.Queryer, s store.Row, installation string) (wire.Meter, wire.Cursor, *wire.Cursor, error) {
	m, c, p, err := billing.AuditReceiptTail(ctx, q, s)
	if errors.Is(err, billing.ErrOwnership) {
		err = fmt.Errorf("计量流 %s 缺少面板对应回执或末尾凭据不一致，请核对第 %d 笔附近的原件", s.S("stream_key"), s.I("last_seq"))
	}
	if err == nil && m.Stream.Site.InstallationID != installation {
		err = fmt.Errorf("计量流 %s 的安装身份不符", s.S("stream_key"))
	}
	return m, c, p, err
}

// A newer unconfirmed issue may exist in SQL. The last applied permit and
// that exact issue are the only valid node positions. Stopping a resource
// records a denial floor rather than creating a replacement permit.
func matchesPermit(row store.Row, p handoff.PermitPosition, s wire.Scope) bool {
	if row.I("blocked_at") > 0 {
		return p.Stopped && p.Denied >= row.I("applied_rev") && p.Revision < p.Denied
	}
	if row.I("planned_until") == 0 && row.I("applied_until") == 0 && p.Stopped {
		return true
	}
	return p.Revision > 0 && (p.Revision == row.I("applied_rev") || p.Revision == row.I("authority_rev")) &&
		p.Policy == row.I("policy_epoch") && p.Mode == row.I("mode_epoch") && p.Scope == wire.Fingerprint("backup-scope", s) &&
		(p.Stopped || p.Frozen || p.Denied < p.Revision && p.Floor <= p.Policy)
}

func matchesCursor(v handoff.StreamPosition, c wire.Cursor) bool {
	if v.Stream != c.Stream || v.Cursor.Stream != v.Stream || v.Cursor.Seq < 0 || v.Pending < 0 || !v.Raw.Covers(v.Cursor.Raw) || !v.Raw.Covers(c.Raw) {
		return false
	}
	if v.Pending == 0 && v.Raw != v.Cursor.Raw || v.Cursor.Final && (!v.Ended || v.Sent != nil || v.Pending > 0) {
		return false
	}
	if p := v.Sent; p != nil {
		if p.Stream != v.Stream || p.Seq != v.Cursor.Seq+1 || !handoff.Digest(p.Digest) || !p.Raw.Covers(v.Cursor.Raw) || !v.Raw.Covers(p.Raw) || !p.Charged.Covers(v.Cursor.Charged) || p.Final && !v.Ended {
			return false
		}
		if *p == c {
			return true
		}
	}
	return v.Cursor == c
}
