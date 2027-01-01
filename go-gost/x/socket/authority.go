package socket

import (
	"context"
	"errors"
	"fmt"
	"github.com/go-gost/x/meter"
	"github.com/go-gost/x/service"
	"log/slog"
	"os"
	"strings"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/authority"
	"github.com/go-gost/x/internal/util/nftforward"
)

// The coordinator is initialized by the acknowledged local startup hook.
// Loading inventory for a connection must not mint a second instance ID.
func (w *WebSocketReporter) openControl(s wire.Session, installation string) error {
	_, instance, _ := nftforward.DefaultCoordinator().Inventory()
	site := wire.Site{InstallationID: installation, NodeID: s.NodeID, InstanceID: instance}
	if w.control == nil {
		boot, e := os.ReadFile("/proc/sys/kernel/random/boot_id")
		if e != nil {
			return e
		}
		_, runErr := os.Stat(authority.RunFile)
		_, restoreErr := os.Lstat(authority.RestoreFile)
		_, keyErr := os.Lstat(authority.KeyFile)
		_, storeErr := os.Lstat(authority.ManifestFile)
		_, dbErr := os.Lstat(authority.StateFile)
		items, meterErr := os.ReadDir("meter")
		fresh := s.ID != "" && errors.Is(runErr, os.ErrNotExist) && errors.Is(restoreErr, os.ErrNotExist) &&
			errors.Is(keyErr, os.ErrNotExist) && errors.Is(storeErr, os.ErrNotExist) && errors.Is(dbErr, os.ErrNotExist) &&
			(errors.Is(meterErr, os.ErrNotExist) || meterErr == nil && len(items) == 0)
		ledger, e := meter.Open("meter", site, fresh)
		if e != nil {
			return e
		}
		d, snap, restore, e := authority.Open(".", authority.Startup{Site: site, Boot: strings.TrimSpace(string(boot)), Now: time.Now().UnixMilli(), Initialize: fresh, ClockTrusted: authority.ClockTrusted(), Ledger: ledger.Reference()})
		if e != nil {
			ledger.Close()
			return e
		}
		if e = nftforward.DefaultCoordinator().AttachLedger(ledger); e != nil {
			_ = d.Close()
			ledger.Close()
			return e
		}
		manager := authority.New(d, snap, nil)
		coord := nftforward.DefaultCoordinator()
		manager.KernelChanged = snap.KernelRef != "" && snap.KernelRef != coord.InitialDigest()
		nftforward.DefaultCoordinator().MeasureWith(manager.MeterTime)
		nftforward.DefaultCoordinator().BindDomainPermit(manager.DomainPermit)
		if err := coord.RecoverAccounting(d.VerifiedShutdown() && !manager.KernelChanged); err != nil {
			_ = d.Close()
			ledger.Close()
			return err
		}
		collector := service.NewCollector(ledger)
		collector.Measure = manager.MeterTime
		service.SetCollector(collector)
		manager.Adapter = &runtimeEngine{manager: manager, collector: collector}
		guard := &authority.Guard{Manager: manager, Book: ledger}
		guard.Notify = service.RequestInventory
		guard.ReadLive = func() {
			for k, e := range collector.Estimate() {
				guard.Failure(k, e)
			}
		}
		guard.Collect = func(active bool) error {
			return nftforward.DefaultCoordinator().MeterTick(w.ctx, active)
		}
		collector.Failure = guard.Failure
		manager.Guard = guard
		delivery := &meter.Delivery{Book: ledger, Fits: service.FitsSettlement, Send: service.SendSettlement, Trouble: guard.Trouble, Workers: 4}
		delivery.Now = func() time.Time { at, _ := manager.MeterTime(); return time.UnixMilli(at) }
		delivery.Confirmed = guard.Confirmed
		w.onConnected = delivery.Reconnected
		service.SetEvidence(manager.Evidence)
		w.control = manager
		collector.CloseControl = d.Close
		collector.Seal = func() error {
			ref, err := coord.ClosedDigest()
			if err != nil {
				return err
			}
			return manager.CheckpointWithKernel(ref)
		}
		if e = manager.Restore(restore); e != nil {
			slog.Warn("local restoration awaiting reconciliation", "class", fmt.Sprintf("%T", e))
		} else {
			ledger.ResumeCleanup()
			slog.Info("local startup check completed", "clean", restore)
		}
		w.workers.Add(6)
		for _, run := range []func(context.Context){guard.Run, delivery.Run, collector.Run, w.maintainKernel, manager.Collect, manager.ServeMigration} {
			go func(f func(context.Context)) { defer w.workers.Done(); f(w.ctx) }(run)
		}
	}
	if s.ID == "" {
		return nil
	}
	return w.control.Session(s.ID, site)
}

func (w *WebSocketReporter) bootstrap() {
	if w.activate == nil {
		return
	}
	site, e := authority.Identity(".")
	if e != nil {
		return
	}
	inv := nftforward.StartupInventory()
	if inv.State != "present" || inv.InstanceID != site.InstanceID {
		return
	}
	// The bootstrap callback initializes only dependencies. The allow-list is
	// intentionally empty even when an earlier shutdown was clean.
	if e = w.activate(wire.Admission{Active: true, InstallationID: site.InstallationID, Services: []string{}}); e != nil {
		return
	}
	if e = w.openControl(wire.Session{NodeID: site.NodeID}, site.InstallationID); e != nil {
		fmt.Printf("本地恢复待核实 %v\n", e)
	}
}

func (r *runtimeEngine) KernelInventory(items []wire.Observation) map[string]*wire.KernelRead {
	pairs := map[wire.Scope]wire.KernelPair{}
	for _, v := range items {
		if v.Scope.Object.Engine != "nftables" {
			continue
		}
		p, ok := r.manager.Prepared(v.Scope)
		if ok && !p.Retired && p.Command.Bundle.Kernel != nil {
			pairs[v.Scope] = *p.Command.Bundle.Kernel
		}
	}
	return nftforward.DefaultCoordinator().ReadPairs(pairs, r.manager.Clock())
}

func (w *WebSocketReporter) maintainKernel(ctx context.Context) {
	var pending bool
	var confirmed, lastOK int64
	report := time.Now().Add(10 * time.Minute)
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			call, stop := context.WithTimeout(ctx, 10*time.Second)
			n, e := nftforward.DefaultCoordinator().Maintain(call, w.control.Clock, w.control.KernelPermits)
			stop()
			if n > 0 {
				confirmed += int64(n)
				lastOK = w.control.Clock()
			}
			if e != nil && !pending {
				slog.Warn("kernel maintenance awaiting evidence", "verified", n, "class", fmt.Sprintf("%T", e))
			}
			if e == nil && pending && n > 0 {
				slog.Info("kernel maintenance confirmed again", "verified", n, "at_ms", lastOK)
			}
			pending = e != nil || pending && n == 0
			if time.Now().After(report) {
				report = time.Now().Add(10 * time.Minute)
				w.control.LogActivity(confirmed, lastOK)
				confirmed = 0
			}
			if n > 0 || e != nil {
				service.RequestInventory()
			}
		}
	}
}

// AuditBackup never starts the coordinator or consumes a shutdown record.
func AuditBackup() (authority.Audit, error) {
	if os.Getenv("FLUXCHAIN_NFT_STATE") != "" {
		return authority.Audit{}, errors.New("请从原部署副本核对 nft-state.json")
	}
	return authority.CheckBackup(".", nftforward.StartupInventory())
}
