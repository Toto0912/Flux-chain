package httpapi

import (
	"context"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/session"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
)

// Names in the startup inventory only describe what exists. The allow-list
// belongs to the installation, and is applied only by the active panel.
func (a *App) localListeners(ctx context.Context, i session.Info) error {
	var start, stop []string
	for _, name := range i.Hello.Startup.Services {
		if !gost.IsLocal(name) {
			continue
		}
		if slices.Contains(a.Config.LocalServices[i.NodeID], name) {
			start = append(start, name)
		} else {
			stop = append(stop, name)
		}
	}
	if len(start)+len(stop) == 0 {
		return nil
	}
	if !i.Active || a.Control == nil || a.maintenance() || !a.current(i.NodeID, i.ID) {
		return wire.ErrRestricted
	}
	scoped := session.WithScope(ctx, gost.LocalScope)
	if len(stop) > 0 {
		if err := a.rpc(scoped, i.NodeID, i.ID, "PauseService", gost.PauseServicesRequest{Services: stop}, nil); err != nil {
			return err
		}
	}
	if len(start) == 0 {
		return nil
	}
	row, err := store.One(ctx, a.DB, "SELECT http,tls,socks FROM node WHERE id=?", i.NodeID)
	if err != nil {
		return err
	}
	if err = a.protocol(ctx, i.NodeID, i.ID, mask(row), nil); err != nil {
		return err
	}
	if err = a.readyKeys(ctx, i.NodeID, i.ID, gost.LocalScope); err != nil {
		return err
	}
	var ack map[string]string
	if err = a.rpc(scoped, i.NodeID, i.ID, "ResumeService", gost.ResumeServicesRequest{Services: start}, &ack); err != nil {
		return err
	}
	if ack["status"] != "resumed" || !a.current(i.NodeID, i.ID) {
		return wire.ErrReconcile
	}
	return nil
}
