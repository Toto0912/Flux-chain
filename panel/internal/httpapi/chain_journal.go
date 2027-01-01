package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"slices"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

type activeSessions map[int64]string

func (a *App) sessions(d route.Definition) (activeSessions, error) {
	pinned := activeSessions{}
	for _, id := range d.Members() {
		i, ok := a.info(id)
		if !ok || !i.Active {
			return nil, reject("节点「%s」离线", d.Name(id))
		}
		pinned[id] = i.ID
	}
	return pinned, nil
}
func (a *App) currentAll(pinned activeSessions) bool {
	for id, sid := range pinned {
		if !a.current(id, sid) {
			return false
		}
	}
	return true
}
func (a *App) action(ctx context.Context, pinned activeSessions, x route.Action) error {
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if !a.current(x.Node, pinned[x.Node]) {
		return session.ErrUnknown
	}
	if e := a.rpc(call, x.Node, pinned[x.Node], x.Method, x.Data, nil); e != nil {
		return e
	}
	if !a.current(x.Node, pinned[x.Node]) {
		return session.ErrUnknown
	}
	return nil
}
func lockChain(ctx context.Context, tx *sql.Tx, old Row) error {
	_, err := lockedChain(ctx, tx, old)
	return err
}

func (c *Call) lockChainChange(tx *sql.Tx, mode string, old Row) error {
	current, err := lockedChain(c.Ctx, tx, old)
	if err != nil || mode != "edit" {
		return err
	}
	return c.checkEdit("转发链配置", chainEditVersion(current))
}

func lockedChain(ctx context.Context, tx *sql.Tx, old Row) (Row, error) {
	r, e := store.One(ctx, tx, "SELECT * FROM forward_chain WHERE id=? FOR UPDATE", old.I("id"))
	if e != nil {
		return nil, e
	}
	for _, key := range []string{"updated_time", "last_probe_time", "status", "selected_path_index", "confirmed_rev", "desired_rev", "policy_epoch"} {
		if r.I(key) != old.I(key) {
			return nil, store.ErrConflict
		}
	}
	return r, forbid(ctx, tx, "当前转发链尚有未确认操作", "SELECT 1 FROM chain_cleanup WHERE chain_id=?", old.I("id"))
}
func createJournal(ctx context.Context, tx *sql.Tx, id int64, kind string, refs []route.Resource, prev Row) error {
	var saved any
	if prev != nil {
		saved = route.Encode(prev.View())
	}
	if refs == nil {
		refs = []route.Resource{}
	}
	_, err := store.Insert(ctx, tx, "chain_cleanup", Row{"chain_id": id, "kind": kind, "resources": route.Encode(refs), "previous_config": saved})
	return err
}
func (a *App) recordChain(ctx context.Context, l route.Layout) error {
	return store.RequireOne(ctx, a.DB, "UPDATE chain_cleanup SET resources=? WHERE chain_id=?", route.Encode(l.Resources()), l.ID)
}
func finishJournal(ctx context.Context, tx *sql.Tx, id int64, mode string, remove bool) error {
	if e := control.OwnerChanged(ctx, tx, "chain", id); e != nil {
		return e
	}
	if e := store.RequireOne(ctx, tx, "DELETE FROM chain_cleanup WHERE chain_id=? AND kind=?", id, mode); e != nil {
		return e
	}
	if _, e := tx.ExecContext(ctx, "DELETE FROM node_port_reservation WHERE owner_kind='chain' AND owner_id=? AND phase='GOST_PENDING'", id); e != nil {
		return e
	}
	if remove {
		return store.RequireOne(ctx, tx, "DELETE FROM forward_chain WHERE id=?", id)
	}
	return nil
}
func (a *App) finishJournal(ctx context.Context, id int64, mode string, remove bool) error {
	return a.DB.Tx(ctx, func(tx *sql.Tx) error { return finishJournal(ctx, tx, id, mode, remove) })
}
func (c *Call) finishChainReply(ctx context.Context, id int64, mode string) Result {
	if e := c.finishJournal(ctx, id, mode, mode == "delete"); e != nil {
		return chainWaiting("操作回执待核实")
	}
	if mode == "delete" {
		return OK(nil)
	}
	return chainResult(c, id)
}

// Only delete objects owned by the recorded chain. Replays are safe after
// a crash between a successful node response and the MySQL checkpoint.
func validResource(id int64, r route.Resource) bool {
	if r.Node <= 0 || id <= 0 {
		return false
	}
	switch r.Kind {
	case "service":
		return r.Name == chainLabel(id)+"_tcp" || r.Name == chainLabel(id)+"_udp" || strings.HasPrefix(r.Name, fmt.Sprintf("fcx_%d_", id))
	case "route":
		return strings.HasPrefix(r.Name, fmt.Sprintf("fcstage_%d_", id)) || strings.HasPrefix(r.Name, fmt.Sprintf("fcroute_%d_", id))
	case "auth":
		return gost.OwnsChainAuther(r.Name, id, r.Node)
	}
	return false
}
func (a *App) removeResource(ctx context.Context, r route.Resource, handoff bool) error {
	switch r.Kind {
	case "service":
		return a.deleteAt(ctx, r.Node, handoff, r.Name)
	case "route":
		return a.deleteChain(ctx, r.Node, r.Name)
	case "auth":
		e := a.call(ctx, r.Node, "DeleteAuthers", gost.DeleteAutherRequest{Auther: r.Name}, nil)
		var remote *wire.RemoteError
		if wire.Missing(e) || errors.As(e, &remote) && remote.Message == "auther "+r.Name+" not found" {
			return nil
		}
		return e
	}
	return store.ErrConflict
}
func (a *App) drainChain(ctx context.Context, id int64, handoff bool) bool {
	return a.clearChain(ctx, id, handoff) == nil
}
func (a *App) clearChain(ctx context.Context, id int64, handoff bool) error {
	r, err := store.One(ctx, a.DB, "SELECT * FROM chain_cleanup WHERE chain_id=?", id)
	if err != nil {
		return store.ErrConflict
	}
	var refs []route.Resource
	if wire.Decode([]byte(r.S("resources")), &refs) != nil || refs == nil {
		return store.ErrConflict
	}
	for _, x := range refs {
		if !validResource(id, x) {
			return store.ErrConflict
		}
	}
	// Ingress first. If its node is offline, don't prevent reachable nodes
	// from retiring. Keep dependencies when a service deletion is not known.
	skipped := map[int64]bool{}
	rank := map[string]int{"service": 0, "route": 1, "auth": 2}
	slices.SortStableFunc(refs, func(a, b route.Resource) int { return rank[a.Kind] - rank[b.Kind] })
	var failure error
	pending := make([]route.Resource, 0, len(refs))
	// Even a large deletion that uses its whole RPC budget must checkpoint
	// the successful nodes, so the next pass starts with the remaining set.
	work := ctx
	if end, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		work, cancel = context.WithDeadline(ctx, end.Add(-min(time.Second, time.Until(end)/6)))
		defer cancel()
	}
	for idx, x := range refs {
		if !skipped[x.Node] && a.online(x.Node) && work.Err() == nil {
			ingress := x.Name == chainLabel(id)+"_udp" || x.Name == chainLabel(id)+"_tcp"
			step, done := cleanupStep(work, len(refs)-idx)
			err := a.removeResource(step, x, handoff && ingress)
			done()
			if err == nil {
				continue
			}
			if failTail(err) {
				failure = err
			}
		}
		if failure == nil {
			failure = session.ErrUnknown
		}

		skipped[x.Node] = true
		pending = append(pending, x)
	}
	if len(pending) == len(refs) {
		return failure
	}
	err = store.RequireOne(ctx, a.DB, "UPDATE chain_cleanup SET resources=? WHERE chain_id=? AND kind=?", route.Encode(pending), id, r.S("kind"))
	return errors.Join(err, failure)
}
func (c *Call) endChain(old Row, mode string) Result {
	id := old.I("id")
	l, e := loadLayout(c.Ctx, c.DB, old)
	if e != nil {
		return Failure(e)
	}
	res := c.local(func(tx *sql.Tx) error {
		if e := lockChain(c.Ctx, tx, old); e != nil {
			return e
		}
		if e := recordStop(c.Ctx, tx, "chain", id, mode); e != nil {
			return e
		}
		return createJournal(c.Ctx, tx, id, mode, l.Resources(), old)
	})
	if res.Code != 0 {
		return res
	}
	c.routes.forget(id)
	ctx, cancel := context.WithTimeout(c.ctx, 15*time.Second)
	defer cancel()
	if c.managed {
		done, e := c.stopChainPlan(ctx, id, mode, nil)
		if e != nil {
			return pendingPublication("chain-stop", id, e)
		}
		if done {
			if mode == "delete" {
				return OK(nil)
			}
			return chainResult(c, id)
		}
	}
	if mode == "pause" {
		if e = c.pauseChain(ctx, l, mode); e != nil {
			return chainWaiting("正在等待入口暂停确认")
		}
		return chainResult(c, id)
	}
	if !c.drainChain(ctx, id, false) {
		return chainWaiting("正在等待节点删除确认")
	}
	return c.finishChainReply(ctx, id, mode)
}
func (a *App) pauseChain(ctx context.Context, l route.Layout, mode string) error {
	n := l.EntryName()
	if e := a.pauseAt(ctx, l.Entry, n+"_tcp", n+"_udp"); e != nil {
		return e
	}
	return a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if e := store.RequireOne(ctx, tx, "UPDATE forward_chain SET status=0,updated_time=? WHERE id=?", millis(), l.ID); e != nil {
			return e
		}
		return finishJournal(ctx, tx, l.ID, mode, false)
	})
}
func (a *App) pushChain(ctx context.Context, l route.Layout, only map[int64]bool) error {
	pinned, e := a.sessions(l.Definition)
	if e != nil {
		return e
	}
	if len(l.Paths) == 0 || l.NFT {
		return store.ErrConflict
	}
	key := a.Auth.Keys.EchoKey()
	for _, cmd := range l.Downstream(key) {
		if only == nil || only[cmd.Node] {
			if e := a.action(ctx, pinned, cmd); e != nil {
				return reject("节点「%s」配置未确认，%s", l.Name(cmd.Node), explain(e))
			}
		}
	}
	selected := l.Selected()
	p := l.Paths[selected]
	if l.Strategy == "latency" && (only == nil || only[p.Exit().ID]) {
		if target := l.Target(p.Active); target > 0 {
			if e = a.action(ctx, pinned, l.Pin(selected, target, key)); e != nil {
				return e
			}
		}
	}
	if !a.currentAll(pinned) {
		return session.ErrUnknown
	}
	if only == nil || only[l.Entry] {
		if e = a.action(ctx, pinned, l.Ingress(selected, false, l.Rule.I("status") == 0)); e != nil {
			return e
		}
	}
	if !a.currentAll(pinned) {
		return session.ErrUnknown
	}
	return nil
}
