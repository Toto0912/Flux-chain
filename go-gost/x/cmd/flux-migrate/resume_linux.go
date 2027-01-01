//go:build linux

package main

import (
	"context"
	"errors"
	"os"
	"time"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	"github.com/go-gost/x/authority"
	n "github.com/go-gost/x/internal/util/nftforward"
)

func (s *session) archive() n.LegacyArchive {
	f := s.Agent
	return n.LegacyArchive{Source: h.Source, Batch: s.Batch, Stopped: true, Backup: f.Backup, Inventory: f.Inventory, InstanceID: f.Instance, NodeID: s.Role}
}

// A disconnected terminal can safely reissue the original result only
// after a local check. The status command does not change a service.
func (s *session) verifyNodeReceipt() error {
	f := s.Agent
	if e := s.configuration(); e != nil {
		return e
	}
	if e := s.checkPackage(); e != nil {
		return e
	}
	switch s.Phase {
	case h.Ready:
		return s.nodeReady()
	case h.Freeze:
		if _, e := inspectService(s.expected(), false); e != nil {
			return e
		}
		if _, e := s.checkBackup("original", f.Instance, f.Backup); e != nil {
			return e
		}
		inv := n.StartupInventory()
		if inv.State == "unverified" || inv.InstanceID != f.Instance || inv.Pending != 0 || inv.InventoryDigest != f.Inventory {
			return h.ErrMismatch
		}
		if inv.State == "present" {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, e := n.VerifyStoppedLegacy(ctx, stateFile, f.Instance, f.Inventory, f.Boot, s.Role)
			return e
		}
		return nil
	case h.Activate, h.Commit, h.Complete:
		if e := s.checkNode(s.Phase != h.Activate); e != nil {
			return e
		}
	case h.Cancel:
		if _, e := inspectService(s.expected(), true); e != nil {
			return e
		}
	default:
		return h.ErrMismatch
	}
	policy := f.Policy
	if s.Phase == h.Activate {
		policy = "disabled"
	}
	st, e := serviceState()
	if e != nil || st.Policy != policy {
		return errors.New("服务启停策略已变化，请复核后续做")
	}
	return nil
}

func (s *session) resumeNode() error {
	if s.Pending != nil {
		return s.doNode()
	}
	if s.Phase != h.Activate && s.Phase != h.Commit {
		return s.showNode()
	}
	if e := s.checkPackage(); e != nil {
		return e
	}
	if e := s.configuration(); e != nil {
		return e
	}
	if e := expect(exe, s.targetNode()); e != nil {
		return e
	}
	st, e := serviceState()
	if e != nil {
		return e
	}
	if st.State != "active" {
		if e = s.record("resume-pinned-v2", s.Role); e != nil {
			return e
		}
		if e = s.checkArchivedBoot(); e != nil {
			return e
		}
		if e = ensureStarted(s.targetNode()); e != nil {
			return e
		}
	}
	return s.showNode()
}
func (s *session) checkArchivedBoot() error {
	f := s.Agent
	if f.Instance == "" {
		return nil
	}
	for _, path := range []string{authority.StateFile, authority.ManifestFile, authority.RunFile, authority.KeyFile, authority.StateFile + ".new", authority.ManifestFile + ".pending", "authority.json", "authority.json.bak", authority.RestoreFile, "meter"} {
		if _, e := os.Lstat(path); e == nil {
			return nil
		} else if !os.IsNotExist(e) {
			return e
		}
	}
	if _, e := s.checkBackup("original", f.Instance, f.Backup); e != nil {
		return e
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	return n.RebuildArchivedFence(ctx, stateFile, f.Boot, s.archive())
}
