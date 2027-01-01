package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type accounts struct {
	l    *Ledger
	f, g Row
}

func lookup(ctx context.Context, tx *sql.Tx, q string, args ...any) (Row, error) {
	r, e := store.One(ctx, tx, q, args...)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, nil
	}
	return r, e
}
func lockAccounts(ctx context.Context, tx *sql.Tx, m wire.Meter, now int64) (accounts, error) {
	var a accounts
	u, e := lookup(ctx, tx, "SELECT * FROM user WHERE id=? FOR UPDATE", m.UserID)
	if e != nil {
		return a, e
	}
	a.l = &Ledger{ctx, tx, u, time.UnixMilli(now)}
	name := "forward"
	if m.StatsOnly {
		name = "forward_chain"
	}
	a.f, e = lookup(ctx, tx, "SELECT * FROM "+name+" WHERE id=? FOR UPDATE", m.Owner.OwnerID)
	if e != nil {
		return a, e
	}
	if a.f != nil && a.f.Has("user_id") && a.f.I("user_id") != m.UserID {
		return a, ErrOwnership
	}
	if m.GrantID > 0 {
		a.g, e = lookup(ctx, tx, "SELECT * FROM user_tunnel WHERE id=? AND user_id=? AND tunnel_id=? FOR UPDATE", m.GrantID, m.UserID, m.TunnelID)
	}
	return a, e
}

// Register persists the actual read before opening an entry. The identity
// is never reconstructed later from a display name or the current tunnel.
func Register(ctx context.Context, tx *sql.Tx, m wire.Meter, p wire.Price, at int64) error {
	if !m.Valid() || !p.Valid() || p.Base != m.Origin || len(m.BindingID) > 64 || at <= 0 {
		return ErrInvalid
	}
	a, e := lockAccounts(ctx, tx, m, at)
	if e != nil {
		return e
	}
	if a.l.Owner == nil || a.f == nil {
		return ErrOwnership
	}
	if m.Engine == "gost" {
		s, ok := Parse(m.ServiceName)
		if !ok || s.ID != m.Owner.OwnerID || s.Chain != m.StatsOnly || s.Protocol == "tls" || !s.Chain && (s.UID != m.UserID || s.Grant != m.GrantID) {
			return ErrOwnership
		}
	}
	if m.StatsOnly {
		if a.f.I("in_node_id") != m.Stream.Site.NodeID || !sameRate(p.Ratio, "1") || p.FlowMode != 1 {
			return ErrOwnership
		}
	} else {
		if m.GrantID == 0 && a.l.Owner.I("role_id") != 0 || m.GrantID > 0 && a.g == nil {
			return ErrOwnership
		}
		t, err := store.One(ctx, tx, "SELECT in_node_id,traffic_ratio,flow FROM tunnel WHERE id=? LOCK IN SHARE MODE", m.TunnelID)
		if err != nil {
			return err
		}
		if t.I("in_node_id") != m.Stream.Site.NodeID || !sameRate(t.S("traffic_ratio"), p.Ratio) || t.I("flow") != p.FlowMode {
			return ErrOwnership
		}
	}
	for _, r := range []Row{a.l.Owner, a.g} {
		if r != nil {
			if e = a.l.Settle(r, nil); e != nil {
				return e
			}
		}
	}
	key := m.Stream.Key()
	current, e := lookup(ctx, tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
	if e != nil {
		return e
	}
	if current != nil {
		if !matches(current, m) || current.S("state") != "active" || current.I("pricing_rev") != p.PricingRev {
			return ErrOwnership
		}
		return verifyPrice(ctx, tx, key, p, p.Base, false)
	}
	if !m.StatsOnly {
		blocked, e := store.Scalar(ctx, tx, "SELECT COUNT(*) FROM meter_stream WHERE user_id=? AND state='gap' AND owner_kind='forward'", m.UserID)
		if e != nil {
			return e
		}
		if blocked != 0 {
			return ErrGap
		}
	}
	// Serializing on the user prevents concurrent deliveries creating a second
	// stream for the same physical metering point.
	rows, e := store.Rows(ctx, tx, "SELECT identity_json FROM meter_stream WHERE binding_id=? AND meter_epoch=? FOR UPDATE", m.BindingID, m.Stream.MeterEpoch)
	if e != nil {
		return e
	}
	for _, r := range rows {
		var old wire.Meter
		if wire.Strict([]byte(r.S("identity_json")), &old) != nil || old.Stream.Site != m.Stream.Site || old.UserID != m.UserID || old.Owner != m.Owner || old.GrantID != m.GrantID || old.ResourceID == m.ResourceID && old.ServiceName == m.ServiceName {
			return ErrOwnership
		}
	}
	b, e := json.Marshal(m)
	if e != nil {
		return e
	}
	_, e = store.Insert(ctx, tx, "meter_stream", Row{"stream_key": key, "node_id": m.Stream.Site.NodeID, "instance_id": m.Stream.Site.InstanceID, "meter_epoch": m.Stream.MeterEpoch,
		"binding_id": m.BindingID, "user_id": m.UserID, "grant_id": m.GrantID, "tunnel_id": m.TunnelID, "owner_kind": m.Owner.OwnerKind, "owner_id": m.Owner.OwnerID, "generation": m.Generation,
		"engine": m.Engine, "identity_json": string(b), "state": "active", "raw_d": m.Origin.D, "raw_u": m.Origin.U, "pricing_rev": p.PricingRev, "updated_at": at})
	if e != nil {
		return e
	}
	return insertPrice(ctx, tx, key, p, "origin", "active", at)
}
func matches(r Row, m wire.Meter) bool {
	var got wire.Meter
	return wire.Strict([]byte(r.S("identity_json")), &got) == nil && m == got && r.S("stream_key") == m.Stream.Key() && r.I("user_id") == m.UserID && r.I("grant_id") == m.GrantID && r.I("tunnel_id") == m.TunnelID && r.I("owner_id") == m.Owner.OwnerID && r.S("owner_kind") == m.Owner.OwnerKind && r.S("binding_id") == m.BindingID && r.S("engine") == m.Engine && r.I("node_id") == m.Stream.Site.NodeID && r.S("instance_id") == m.Stream.Site.InstanceID && r.I("meter_epoch") == m.Stream.MeterEpoch && r.I("generation") == m.Generation
}
func position(r Row, base string) (wire.Position, error) {
	d, e := strconv.ParseUint(r.S(base+"_d"), 10, 64)
	if e != nil {
		return wire.Position{}, e
	}
	u, e := strconv.ParseUint(r.S(base+"_u"), 10, 64)
	return wire.Position{D: d, U: u}, e
}

// CheckedCursor is the same identity and position validation as settlement.
// The cutover verifier compares it with the original, not a new zero point.
func CheckedCursor(r Row, m wire.Meter) (wire.Cursor, error) {
	if !matches(r, m) {
		return wire.Cursor{}, ErrOwnership
	}
	return cursor(r)
}
func cursor(r Row) (wire.Cursor, error) {
	var m wire.Meter
	var c wire.Cursor
	if wire.Strict([]byte(r.S("identity_json")), &m) != nil || !matches(r, m) {
		return c, ErrOwnership
	}
	c.Stream, c.Seq, c.Digest, c.Final = m.Stream, r.I("last_seq"), r.S("last_digest"), r.S("state") == "ended"
	var e error
	c.Raw, e = position(r, "raw")
	if e != nil {
		return c, e
	}
	c.Charged, e = position(r, "charged")
	return c, e
}

func snapshotBalance(ctx context.Context, q store.Queryer, r Row) (wire.Balance, error) {
	v, e := balanceState(ctx, q, balanceKind(r), r.I("id"), false)
	if e != nil {
		return wire.Balance{}, e
	}
	limited := balanceKind(r) == Grant || r.I("role_id") != 0
	amount := Balance(r)
	left := uint64(math.MaxUint64)
	if amount.IsUint64() {
		left = amount.Uint64()
	}
	expires := int64(0)
	if limited {
		expires = max(0, r.I("exp_time"))
		if r.I("status") != 1 {
			left = 0
		}
	}
	return wire.Balance{Period: period(v), BalanceRev: v.I("balance_rev"), ExpiresAt: expires, Limited: wire.Limited(limited), RemainingBytes: left}, nil
}

// Snapshot reads ordinary MVCC rows only. No locking read is allowed between
// the first balance and the last cursor. Paging starts after materialization.
func Snapshot(ctx context.Context, db *store.DB, site wire.Site, uid int64, capBytes uint64) (wire.Wallet, error) {
	return snapshot(ctx, db, site, uid, capBytes, nil)
}
func snapshot(ctx context.Context, db *store.DB, site wire.Site, uid int64, capBytes uint64, between func()) (wire.Wallet, error) {
	w := wire.Wallet{OfflineCapBytes: capBytes}
	if !site.Valid() || uid <= 0 || capBytes == 0 {
		return w, ErrInvalid
	}
	tx, e := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if e != nil {
		return w, e
	}
	defer tx.Rollback()
	u, e := store.One(ctx, tx, "SELECT * FROM user WHERE id=?", uid)
	if e != nil {
		return w, e
	}
	if w.UserBalance, e = snapshotBalance(ctx, tx, u); e != nil {
		return w, e
	}
	grants, e := store.Rows(ctx, tx, "SELECT * FROM user_tunnel WHERE user_id=? ORDER BY id", uid)
	if e != nil {
		return w, e
	}
	for _, g := range grants {
		b, e := snapshotBalance(ctx, tx, g)
		if e != nil {
			return w, e
		}
		w.GrantBalances = append(w.GrantBalances, b)
	}
	if between != nil {
		between()
	}
	rows, e := store.Rows(ctx, tx, "SELECT stream_key,user_id,grant_id,tunnel_id,owner_id,owner_kind,binding_id,engine,node_id,instance_id,meter_epoch,generation,identity_json,last_seq,last_digest,state,raw_d,raw_u,charged_d,charged_u FROM meter_stream WHERE user_id=? AND node_id=? AND instance_id=? ORDER BY stream_key", uid, site.NodeID, site.InstanceID)
	if e != nil {
		return w, e
	}
	for _, r := range rows {
		c, e := cursor(r)
		if e != nil {
			return w, e
		}
		if c.Stream.Site != site {
			return w, ErrOwnership
		}
		w.Cursors = append(w.Cursors, c)
	}
	if e = tx.Commit(); e != nil {
		return w, e
	}
	w.SnapshotID = w.Sum()
	if !w.Valid() {
		return wire.Wallet{}, ErrInvalid
	}
	return w, nil
}

// Origin is captured at the same commit that registers both directions.
func Origin(ctx context.Context, tx *sql.Tx, m wire.Meter, price wire.Price, at int64) (*wire.MeterOrigin, error) {
	u, e := balanceState(ctx, tx, "user", m.UserID, false)
	if e != nil {
		return nil, e
	}
	v := &wire.MeterOrigin{Price: price, At: at, User: period(u)}
	if m.GrantID > 0 {
		g, e := balanceState(ctx, tx, "grant", m.GrantID, false)
		if e != nil {
			return nil, e
		}
		v.Grant = period(g)
	}
	return v, nil
}
