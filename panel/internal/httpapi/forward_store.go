package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"slices"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func (c *Call) owned(table string, id int64) (Row, error) {
	r, e := c.One("SELECT * FROM "+store.Ident(table)+" WHERE id=?", id)
	if e != nil {
		return nil, e
	}
	if !c.Admin() && r.I("user_id") != c.Actor.ID {
		return nil, reject("规则不存在或无权访问")
	}
	return r, nil
}
func (a *App) speed(ctx context.Context, sid, tid int64) (Row, error) {
	return store.One(ctx, a.DB, "SELECT * FROM speed_limit WHERE id=? AND tunnel_id=?", sid, tid)
}
func loadSpec(ctx context.Context, q store.Queryer, f Row, owner Row, lock bool) (forwardSpec, error) {
	s := forwardSpec{Rule: f, Owner: owner}
	uid, tid := f.I("user_id"), f.I("tunnel_id")
	var e error
	if owner == nil {
		s.Owner, e = store.One(ctx, q, "SELECT * FROM user WHERE id=?", uid)
		if e != nil {
			return s, e
		}
	}
	share, write := "", ""
	if lock {
		share = " LOCK IN SHARE MODE"
		write = " FOR UPDATE"
	}
	s.Tunnel, e = store.One(ctx, q, "SELECT * FROM tunnel WHERE id=?"+share, tid)
	if e != nil {
		return s, e
	}
	s.Grant, e = store.One(ctx, q, "SELECT * FROM user_tunnel WHERE user_id=? AND tunnel_id=?"+write, uid, tid)
	if errors.Is(e, sql.ErrNoRows) {
		s.Grant = nil
	} else if e != nil {
		return s, e
	}
	s.Entry, e = store.One(ctx, q, "SELECT * FROM node WHERE id=?", s.Tunnel.I("in_node_id"))
	if e != nil {
		return s, e
	}
	s.Exit = s.Entry
	if s.dual() {
		s.Exit, e = store.One(ctx, q, "SELECT * FROM node WHERE id=?", s.Tunnel.I("out_node_id"))
	}
	return s, e
}
func allowed(s forwardSpec, now int64) bool {
	return (permission.Facts{User: s.Owner, Grant: s.Grant, Tunnel: s.Tunnel, UID: s.Rule.I("user_id"), Engine: s.Rule.S("forward_engine")}).Allowed(now)
}
func (s forwardSpec) capacity(ctx context.Context, q store.Queryer, create bool) error {
	if s.Grant == nil {
		return nil
	}
	uid, tid, id := s.Rule.I("user_id"), s.Rule.I("tunnel_id"), s.Rule.I("id")
	if create {
		count, err := store.Scalar(ctx, q, "SELECT COUNT(*) FROM forward WHERE user_id=? AND id<>?", uid, id)
		if err != nil {
			return err
		}
		if count >= s.Owner.I("num") {
			return reject("账号转发数量已达上限")
		}
	}
	count, err := store.Scalar(ctx, q, `SELECT COUNT(*) FROM forward f LEFT JOIN forward_operation op ON op.forward_id=f.id WHERE f.user_id=? AND f.id<>? AND (f.tunnel_id=? OR op.target_tunnel=?)`, uid, id, tid, tid)
	if err != nil {
		return err
	}
	if count >= s.Grant.I("num") {
		return reject("隧道转发数量已达上限，包含正在迁入的规则")
	}
	return nil
}
func (s forwardSpec) allocate(ctx context.Context, q store.Queryer, old Row) error {
	return s.allocateAvoiding(ctx, q, old, nil)
}

func (s forwardSpec) allocateAvoiding(ctx context.Context, q store.Queryer, old Row, avoid occupied) error {
	f, t := s.Rule, s.Tunnel
	used, e := ports(ctx, q, "forward", old.I("id"))
	if e != nil {
		return e
	}
	destination := s.Exit.I("id")
	allocate := func(n Row, port int64, key string, listen ...string) error {
		id := n.I("id")
		forbidden := loops(n, destination, f.S("remote_addr"), listen...)
		for p := range forbidden {
			used.add(id, p)
		}
		if port != 0 {
			if forbidden[port] {
				return reject("端口 %d 与本机转发目标相同，无法转发到自身", port)
			}
			if port < n.I("port_sta") || port > n.I("port_end") {
				return reject("节点「%s」端口范围为 %d 至 %d", n.S("name"), n.I("port_sta"), n.I("port_end"))
			}
			if used[id][port] {
				return portConflict(ctx, q, "forward", old.I("id"), id, port, reject("节点「%s」端口 %d 已占用", n.S("name"), port))
			}
			used.add(id, port)
		} else {
			for p := range avoid[id] {
				used.add(id, p)
			}
			port = used.first(n)
			if port <= 0 {
				if len(avoid[id]) > 0 {
					role := "入口"
					if key == "out_port" {
						role = "出口"
					}
					return reject("%s节点暂无可自动分配的端口。近期被占用的端口会临时跳过，请稍后再试", role)
				}
				return reject("节点「%s」没有可用端口", n.S("name"))
			}
		}
		f[key] = port
		return nil
	}
	if err := allocate(s.Entry, f.I("in_port"), "in_port", t.S("tcp_listen_addr"), t.S("udp_listen_addr")); err != nil {
		return err
	}
	f["out_port"] = nil
	if s.dual() {
		var exit int64
		if old.I("tunnel_id") == t.I("id") && !loops(s.Exit, destination, f.S("remote_addr"))[old.I("out_port")] {
			exit = old.I("out_port")
		}
		return allocate(s.Exit, exit, "out_port")
	}
	return nil
}

// Only a server-generated rollback can change engine ownership without
// authorizing a new service. Edits, previews and resumes still require access.
func pausedRollback(mode string, old, next Row) bool {
	return mode == "rollback" && old.I("status") == 0 && old.S("effective_engine") == "nftables" &&
		next.S("forward_engine") == "gost" && old.I("id") == next.I("id") &&
		old.I("user_id") == next.I("user_id") && old.I("tunnel_id") == next.I("tunnel_id")
}

func (a *App) preconditions(ctx context.Context, q store.Queryer, s forwardSpec, old Row, mode string) error {
	stopOnly := a.managed && pausedRollback(mode, old, s.Rule)
	if err := s.checkTargets(); err != nil {
		return err
	}
	if s.Rule.S("forward_engine") == "nftables" && s.Grant.I("speed_id") != 0 {
		return reject("当前授权已绑定限速规则，请使用 GOST")
	}
	if !stopOnly && !allowed(s, millis()) {
		return reject("账号或隧道未授权、已到期或额度已用尽")
	}
	// Apply the same meter eligibility check as activation before
	// reserving ports, accepting a request or allocating a new root.
	// A detached old rule can still hold the user's metering gap.
	if a.managed {
		blocked, err := billing.Unverified(ctx, q, s.Rule.I("user_id"), wire.Owner{OwnerKind: "forward", OwnerID: s.Rule.I("id")})
		if err != nil {
			return err
		}
		if blocked {
			return reject("账号有未核实的计量缺口，请先核实原始计量记录")
		}
	}
	if id := s.Grant.I("speed_id"); !stopOnly && id > 0 {
		ok, e := exists(ctx, q, "SELECT 1 FROM speed_limit WHERE id=? AND tunnel_id=?", id, s.Tunnel.I("id"))
		if e != nil {
			return e
		}
		if !ok {
			return reject("授权限速已失效，请更换或清除")
		}
	}
	if old.I("id") == 0 || old.I("tunnel_id") != s.Rule.I("tunnel_id") {
		if err := s.capacity(ctx, q, old.I("id") == 0); err != nil {
			return err
		}
	}
	// A paused rollback cannot start a monitor. Resume will check capacity.
	if !stopOnly {
		if err := healthCapacity(ctx, q, s.Rule, s.Tunnel, old); err != nil {
			return err
		}
	}
	nodes := []Row{s.Entry}
	if s.dual() {
		nodes = append(nodes, s.Exit)
	}
	for _, n := range nodes {
		id := n.I("id")
		if a.managed {
			if err := replacementGuard(ctx, q, id); err != nil {
				return err
			}
		}
		if !a.online(id) {
			return reject("节点「%s」当前离线", n.S("name"))
		}
		if err := forbid(ctx, q, fmt.Sprintf("节点「%s」仍有规则待清理，请先确认节点清理记录", n.S("name")), `SELECT 1 FROM forward_operation op LEFT JOIN forward f ON f.id=op.forward_id WHERE f.id IS NULL AND ((old_entry=? AND (remaining & 7)<>0) OR (old_exit=? AND (remaining & 8)<>0) OR (new_entry=? AND (remaining & 112)<>0) OR (new_exit=? AND (remaining & 128)<>0))`, id, id, id, id); err != nil {
			return err
		}
	}
	return nil
}
func lockedForward(ctx context.Context, tx *sql.Tx, id int64) (*billing.Ledger, Row, error) {
	uid, e := store.Scalar(ctx, tx, "SELECT user_id FROM forward WHERE id=?", id)
	if e != nil {
		return nil, nil, e
	}
	l, e := billing.Lock(ctx, tx, uid)
	if e != nil {
		return nil, nil, e
	}
	r, e := store.One(ctx, tx, "SELECT * FROM forward WHERE id=? AND user_id=? FOR UPDATE", id, uid)
	return l, r, e
}
func settleSpec(l *billing.Ledger, s forwardSpec) error {
	l.Now = time.Now()
	if err := l.Settle(l.Owner, nil); err != nil {
		return err
	}
	if s.Grant != nil {
		return l.Settle(s.Grant, nil)
	}
	return nil
}
func allowedStatus(mode string, state int64) bool {
	switch mode {
	case "edit", "sync":
		return state == 1 || state == -1
	case "resume":
		return state == 0
	case "repair":
		return state == 1
	default:
		return false
	}
}

func reserveGost(ctx context.Context, q store.Queryer, s forwardSpec, token, phase string) error {
	for _, p := range [][2]int64{{s.Tunnel.I("in_node_id"), s.Rule.I("in_port")}, {s.Tunnel.I("out_node_id"), s.Rule.I("out_port")}} {
		if p[0] <= 0 || p[1] <= 0 {
			continue
		}
		_, e := store.Insert(ctx, q, "node_port_reservation", Row{"owner_kind": "forward", "owner_id": s.Rule.I("id"), "node_id": p[0], "port": p[1], "reservation_id": token, "phase": phase, "updated_at": millis()})
		if store.Duplicate(e) {
			existing, err := store.One(ctx, q, "SELECT owner_kind,owner_id FROM node_port_reservation WHERE node_id=? AND port=?", p[0], p[1])
			if err != nil {
				return err
			}
			if existing.S("owner_kind") == "forward" && existing.I("owner_id") == s.Rule.I("id") {
				continue
			}
			return reject("端口 %d 已被占用", p[1])
		}
		if e != nil {
			return e
		}
	}
	return nil
}
func releaseGost(ctx context.Context, q store.Queryer, id int64) error {
	_, e := q.ExecContext(ctx, "DELETE FROM node_port_reservation WHERE owner_kind='forward' AND owner_id=? AND phase IN ('GOST_PENDING','GOST_CLEANUP')", id)
	return e
}
func sameRule(a, b Row) bool {
	for _, key := range []string{"tunnel_id", "in_port", "out_port", "remote_addr", "strategy", "probe_mode", "udp_echo_port", "interface_name", "target_health_config", "forward_engine", "nft_target_family"} {
		if a.S(key) != b.S(key) {
			return false
		}
	}
	return true
}
func copyFields(r Row, fields ...string) Row {
	v := Row{}
	for _, key := range fields {
		v[key] = r[key]
	}
	return v
}
func forwardFields(f Row) Row {
	return copyFields(f, "name", "tunnel_id", "remote_addr", "in_port", "out_port", "interface_name", "probe_mode", "udp_echo_port", "target_health_config", "strategy", "forward_engine", "nft_target_family")
}
func activeNodeIDs(s forwardSpec) []int64 {
	v := []int64{s.Entry.I("id")}
	if s.dual() {
		v = append(v, s.Exit.I("id"))
	}
	return slices.Compact(v)
}
