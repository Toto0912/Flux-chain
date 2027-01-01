package httpapi

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/route"
	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func (a *App) recoverFailedChain(id int64, mode string, cause error) Result {
	ctx, cancel := context.WithTimeout(a.ctx, 8*time.Second)
	defer cancel()
	if err := a.reconcileChain(ctx, id); err != nil {
		return chainWaiting("部署未确认，正在核对节点配置")
	}
	if mode == "edit" {
		return Fail("更新失败，已恢复原配置。" + explain(cause))
	}
	if mode == "resume" {
		return Fail("恢复失败，入口仍处于暂停状态。" + explain(cause))
	}
	return Fail("创建失败，已清理相关服务。" + explain(cause))
}
func (a *App) reconcileChain(ctx context.Context, id int64) error {
	j, e := store.One(ctx, a.DB, "SELECT * FROM chain_cleanup WHERE chain_id=?", id)
	if e != nil {
		return e
	}
	r, e := a.chain(ctx, id)
	if e != nil {
		return e
	}
	mode := j.S("kind")
	if a.managed && mode == pathJournal {
		return a.finishPath(ctx, r, j)
	}
	if mode == "probe" {
		return a.restoreProbe(ctx, r, j)
	}
	if isNFTChain(r) || mode != "pause" && mode != "resume" && mode != "create" && mode != "delete" && mode != "edit" && mode != "repair" {
		if a.nftChainRecovery == nil {
			return store.ErrConflict
		}
		return a.nftChainRecovery(ctx, r, j)
	}
	if a.managed {
		p, e := loadChainPlan(j)
		if e != nil {
			return e
		}
		if mode == "pause" || mode == "delete" {
			done, e := a.stopChainPlan(ctx, id, mode, p)
			if e != nil || done {
				return e
			}
		} else if p != nil && (mode == "create" || mode == "resume" || mode == "edit" || mode == "repair") {
			return a.publishChain(ctx, id, mode, p)
		}
	}
	switch mode {
	case "pause", "resume":
		l, e := loadLayout(ctx, a.DB, r)
		if e != nil {
			return e
		}
		// A lost resume response does not prove the service was absent.
		return a.pauseChain(ctx, l, mode)
	case "create", "delete":
		if !a.drainChain(ctx, id, false) {
			return session.ErrUnknown
		}
		return a.finishJournal(ctx, id, mode, true)
	case "repair", "edit":
		old, e := savedChain(j.S("previous_config"))
		if e != nil || old.I("id") != id {
			return store.ErrConflict
		}
		if isNFTChain(old) {
			if a.nftChainRecovery == nil {
				return store.ErrConflict
			}
			return a.nftChainRecovery(ctx, r, j)
		}
		l, e := loadLayout(ctx, a.DB, old)
		if e != nil {
			return e
		}
		var only map[int64]bool
		if mode == "repair" {
			if wire.Convert(old["repairNodes"], &only) != nil || len(only) == 0 {
				return store.ErrConflict
			}
		}
		if !a.drainChain(ctx, id, false) {
			return session.ErrUnknown
		}
		if e = a.checkMembers(ctx, a.DB, l.Definition); e != nil {
			return e
		}
		if e = a.DB.Tx(ctx, func(tx *sql.Tx) error {
			if err := store.RequireOne(ctx, tx, "UPDATE chain_cleanup SET resources=? WHERE chain_id=? AND kind=?", route.Encode(filterRefs(l.Resources(), only)), id, mode); err != nil {
				return err
			}
			// Keep both configurations reserved until rollback has taken effect.
			if mode == "edit" {
				if err := reserveChain(ctx, tx, r, wire.ID()); err != nil {
					return err
				}
			}
			return nil
		}); e != nil {
			return e
		}
		if len(l.Paths) > 0 {
			if e = a.pushChain(ctx, l, only); e != nil {
				return e
			}
		}
		old["updated_time"] = max(millis(), r.I("updated_time")+1)
		old["last_probe_time"] = 0
		return a.DB.Tx(ctx, func(tx *sql.Tx) error {
			if e := store.Update(ctx, tx, "forward_chain", chainData(old), "id=?", id); e != nil {
				return e
			}
			return finishJournal(ctx, tx, id, mode, false)
		})
	}
	return store.ErrConflict
}
func filterRefs(all []route.Resource, nodes map[int64]bool) []route.Resource {
	if nodes == nil {
		return all
	}
	refs := []route.Resource{}
	for _, r := range all {
		if nodes[r.Node] {
			refs = append(refs, r)
		}
	}
	return refs
}
func (a *App) chainCleanup(ctx context.Context) error {
	rows, e := store.Rows(ctx, a.DB, "SELECT chain_id AS id,kind FROM chain_cleanup ORDER BY chain_id")
	if e != nil {
		return e
	}
	dispatch(ctx, rows, 4, func(ctx context.Context, r Row) {
		id := r.I("id")
		claim := a.chains.claim
		switch r.S("kind") {
		case pathJournal, "nft-deploy", "nft-route", "switch-gost":
			claim = a.chains.claimBackground
		}
		if !claim(id) {
			return
		}
		defer a.chains.release(id)
		rpc, cancel := context.WithTimeout(ctx, 35*time.Second)
		defer cancel()
		_ = a.reconcileChain(rpc, id)
	})
	return nil
}

type chainCheck struct {
	node   int64
	sid    string
	at     int64
	status map[string]bool
}

func (a *App) checkChainInventory(_ context.Context, i session.Info, inv wire.Inventory) error {
	check := &chainCheck{i.NodeID, i.ID, millis(), map[string]bool{}}
	for _, s := range inv.Services {
		if s != nil {
			check.status[s.Name] = s.Metadata["paused"] != true && s.Status != nil && (s.Status.State == "ready" || s.Status.State == "running")
		}
	}
	for _, r := range inv.Chains {
		if r != nil {
			check.status[r.Name] = true
		}
	}
	for _, r := range inv.Authers {
		if r != nil {
			check.status[r.Name] = true
		}
	}
	a.routes.inventories.Store(i.NodeID, check)
	return nil
}

// Process reports outside the HTTP handler, merging nodes that restart
// together. Never tear down a healthy peer on an unrelated reconnect.
func (a *App) repairChains(ctx context.Context) error {
	batch := map[int64]*chainCheck{}
	a.routes.inventories.Range(func(k, v any) bool {
		x := v.(*chainCheck)
		if a.current(x.node, x.sid) {
			batch[x.node] = x
		} else {
			a.routes.inventories.CompareAndDelete(k, x)
		}
		return true
	})
	if len(batch) == 0 {
		return nil
	}
	rows, e := store.Rows(ctx, a.DB, `SELECT f.* FROM forward_chain f LEFT JOIN chain_cleanup j ON f.id=j.chain_id WHERE f.effective_engine='gost' AND f.chain_engine='gost' AND j.chain_id IS NULL AND NOT EXISTS(SELECT 1 FROM resource_authority a WHERE a.owner_kind='chain' AND a.owner_id=f.id AND a.purpose<>'retired')`)
	if e != nil {
		return e
	}
	retry := false
	for _, f := range rows {
		if a.managed && f.I("status") != 1 {
			continue
		}
		// Authenticator names are derived from each relay credential.
		d, e := definition(ctx, a.DB, f)
		if e != nil {
			continue
		}
		l, e := route.Load(d)
		if e != nil || len(l.Paths) == 0 {
			continue
		}
		only := map[int64]bool{}
		for _, ref := range l.Resources() {
			ch := batch[ref.Node]
			if ch == nil || ch.at < f.I("updated_time") {
				continue
			}
			active, ok := ch.status[ref.Name]
			expect := !(f.I("status") == 0 && ref.Node == d.Entry && ref.Kind == "service")
			if !ok || active != expect {
				only[ref.Node] = true
			}
		}
		if len(only) == 0 {
			continue
		}
		if !a.chains.claim(d.ID) {
			retry = true
			continue
		}
		e = a.beginRepair(ctx, l, only, batch)
		a.chains.release(d.ID)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			retry = true
		}
	}
	if !retry {
		for id, x := range batch {
			a.routes.inventories.CompareAndDelete(id, x)
		}
	}
	return nil
}
func (a *App) beginRepair(ctx context.Context, l route.Layout, only map[int64]bool, proof map[int64]*chainCheck) error {
	for id := range only {
		if !a.current(id, proof[id].sid) {
			return session.ErrUnknown
		}
	}
	if _, err := a.sessions(l.Definition); err != nil {
		return err
	}
	err := a.DB.Tx(ctx, func(tx *sql.Tx) error {
		if err := lockChain(ctx, tx, l.Rule); err != nil {
			return err
		}
		saved := l.Rule.Copy()
		saved["repair_nodes"] = only
		if e := createJournal(ctx, tx, l.ID, "repair", filterRefs(l.Resources(), only), saved); e != nil {
			return e
		}
		if !a.managed {
			return nil
		}
		// A first publication after the old resources have stopped needs
		// the same candidate, meters and commit as a normal creation.
		// Existing generations are repaired from their own authority rows.
		p, err := a.planChain(ctx, tx, l, "repair")
		if err != nil {
			return err
		}
		if len(p.Previous) != 0 || l.Rule.I("status") != 1 {
			return store.ErrConflict
		}
		return saveChainPlan(ctx, tx, l.ID, "repair", saved, p)
	})
	if err == nil {
		a.routes.forget(l.ID)
	}
	return err
}
func (a *App) startChains() {
	a.worker("chain-cleanup", time.Second, a.chainCleanup)
	a.worker("chain-inventory", time.Second, a.repairChains)
	a.startProbes()
}
