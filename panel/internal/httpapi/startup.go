package httpapi

import (
	"context"

	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Check identity before permission to touch disk, the kernel or a registered
// socket. A connection using a copied secret cannot replace a live instance.
func (a *App) authorizeStartup(ctx context.Context, id int64, st wire.Startup) error {
	reject := func(reason string) error {
		if !a.online(id) {
			a.startupIssues.Store(id, reason)
		}
		return engine.ErrIdentity
	}
	switch st.State {
	case "new":
		if st.InstanceID != "" || st.Resources != 0 || st.Pending != 0 || st.InventoryDigest != "" {
			return reject("IDENTITY_UNVERIFIED")
		}
	case "present":
		if st.InstanceID == "" || st.InventoryDigest == "" || st.Resources < 0 || st.Pending < 0 {
			return reject("IDENTITY_UNVERIFIED")
		}
	default:
		return reject("IDENTITY_UNVERIFIED")
	}
	if info, ok := a.info(id); ok && info.Active {
		known := info.Hello.Startup.InstanceID
		if cap, live := a.live(id); live && cap.InstanceID != "" {
			known = cap.InstanceID
		}
		if known != "" && known != st.InstanceID {
			return engine.ErrIdentity
		}
	}
	if a.managed {
		if e := machineIdentity(ctx, a.DB, id, st); e != nil {
			return reject("INSTANCE_CHANGED")
		}
	}
	rows, e := store.Rows(ctx, a.DB, `SELECT DISTINCT `+store.OriginSQL+` pinned,c.instance_id AS cursor_instance FROM engine_resource r
 LEFT JOIN engine_operation o ON o.op_id=r.op_id
 LEFT JOIN engine_usage_cursor c ON c.node_id=r.node_id AND c.resource_id=r.resource_id AND c.meter_epoch=r.meter_epoch
 WHERE r.node_id=? AND r.engine='nftables' AND r.state<>'retired'`, id)
	if e != nil {
		return e
	}
	for _, r := range rows {
		pinned, cursor := r.S("pinned"), r.S("cursor_instance")
		if pinned == "" && cursor == "" {
			return reject("IDENTITY_UNVERIFIED")
		}
		if st.State != "present" || pinned != "" && pinned != st.InstanceID || cursor != "" && cursor != st.InstanceID {
			return reject("INSTANCE_CHANGED")
		}
	}
	return nil
}
