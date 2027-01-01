package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/Toto0912/Flux-chain/shared/handoff"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/httpapi"
	"github.com/Toto0912/Flux-chain/panel/internal/oplog"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("panel stopped", "reason", err.Error())
		os.Exit(1)
	}
}
func run(args []string) error {
	if len(args) > 0 && args[0] == "version" {
		fmt.Println("Flux-chain panel 2.0.0")
		return nil
	}
	if len(args) == 1 && args[0] == "health" {
		return health()
	}
	cfg, err := settings.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(args) > 0 && args[0] == "deployments" {
		return deploymentCommand(ctx, cfg, args[1:])
	}
	if len(args) > 0 && args[0] == "receipts" {
		return receiptCommand(ctx, cfg, args[1:])
	}
	if len(args) > 0 && args[0] == "cutover" {
		return control(ctx, cfg, args[1:])
	}
	if len(args) == 1 && args[0] == "check-logs" {
		fmt.Println(oplog.Preflight(cfg.StateDir))
		return nil
	}
	db, err := store.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	if len(args) > 0 && args[0] == "migrate" {
		return migration(ctx, db, cfg, args[1:])
	}
	if len(args) == 1 && args[0] == "check-backup" {
		return checkBackup(ctx, db, cfg, os.Stdin)
	}
	setup := len(args) == 1 && args[0] == "setup"
	if len(args) > 1 || len(args) == 1 && args[0] != "serve" && !setup {
		return errors.New("usage: panel [serve|setup|migrate|cutover|receipts|deployments|check-backup|version|health]")
	}
	w, e := store.Exclusive(ctx, db)
	if e != nil {
		return e
	}
	defer w.Close()
	var state *cutover.Control
	if !cfg.Maintenance || setup {
		state, e = cutover.Start(ctx, db, w, cfg, setup)
		if e != nil {
			return e
		}

		if setup {
			fmt.Println("v2 installation ready")
			return nil
		}
	}
	closeLog := oplog.Start(cfg.StateDir)
	defer closeLog()
	a, err := httpapi.New(db, cfg)
	if err != nil {
		return err
	}
	defer a.Close()
	// Keep checking the exclusive writer lock until in-flight requests finish.
	watch, endWatch := context.WithCancel(context.Background())
	defer endWatch()
	requests, abort := context.WithCancel(context.Background())
	defer abort()
	go w.Watch(watch, func() { abort(); a.StopWork(); stop() })
	a.Control = state
	a.CheckLock = w.Check
	if state != nil {
		a.Receipts = receiptController(ctx, db, cfg, state)
	}
	if err := a.Start(); err != nil {
		return err
	}
	if state != nil {
		end, e := cutover.Listen(cfg, a.Cutover, maintenanceHandlers(a))
		if e != nil {
			return e
		}
		defer end()
	}
	srv := &http.Server{Addr: cfg.Addr, Handler: a, BaseContext: func(net.Listener) context.Context { return requests }, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 68 * time.Second, IdleTimeout: 75 * time.Second, MaxHeaderBytes: 32768}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	slog.Info("Flux-chain panel", "addr", cfg.Addr, "maintenance", cfg.Maintenance || state.Phase() != cutover.Active)
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
		a.BeginDrain()
		drain, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return srv.Shutdown(drain)
	}
}
func migration(ctx context.Context, db *store.DB, cfg settings.Config, args []string) error {
	action := "check"
	if len(args) > 0 {
		action = args[0]
		args = args[1:]
	}
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	var a store.Acceptance
	var batchEvidence bool
	fs.BoolVar(&batchEvidence, "evidence", false, "read the verified stopped-host record from standard input")
	fs.StringVar(&a.Source, "source", "", "verified deployment version")
	fs.StringVar(&a.Digest, "plan", "", "digest returned by check")
	fs.StringVar(&a.Database, "database", "", "expected DB_NAME")
	fs.StringVar(&a.Batch, "batch", "", "maintenance batch")
	fs.StringVar(&a.Backup, "backup", "", "verified backup reference")
	fs.BoolVar(&a.Stopped, "writers-stopped", false, "all old writers are stopped")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected migration arguments")
	}
	c, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	var p store.Plan
	var frozen *handoff.Frozen
	if action == "freeze" || action == "apply" {
		if expected := os.Getenv("PANEL_BATCH"); expected != "" && expected != a.Batch {
			return cutover.ErrScope
		}
		if batchEvidence {
			if err := readEvidence(&frozen); err != nil {
				return err
			}
		}
		if err = store.AuthorizeFrozen(ctx, c, cfg.Secret, &a, frozen); err != nil {
			return err
		}
	} else if batchEvidence {
		return handoff.ErrMismatch
	}
	switch action {
	case "check":
		p, err = store.Inspect(ctx, c, cfg.Secret)
	case "freeze":
		if e := cutover.BeforeApply(cfg, a); e != nil {
			return e
		}
		p, err = store.Freeze(ctx, c, cfg.Secret, cfg.StateDir, a)
	case "apply":
		if e := cutover.BeforeApply(cfg, a); e != nil {
			return e
		}
		p, err = store.Apply(ctx, c, cfg.Secret, cfg.StateDir, a)
		if err == nil {
			if e := cutover.Seed(cfg, p, a, frozen); e != nil {
				return e
			}
		}
	case "verify":
		p, err = store.Verify(ctx, c, cfg.Secret, a.Digest)
	default:
		return errors.New("expected migrate check, freeze, apply or verify")
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if e := enc.Encode(p); e != nil {
		return e
	}
	if err != nil {
		return fmt.Errorf("migration %s failed, verify database identity, permissions, checkpoint and plan", action)
	}
	if len(p.Blocked) > 0 {
		return errors.New("blocked database schema or invalid business data")
	}
	return nil
}
