package authority

import wire "github.com/Toto0912/Flux-chain/shared/protocol"

// ModeState is part of the signed authority snapshot. Each owner uses its
// own mode at this instance. A maintenance change never advances the whole
// node's session or resets the shared wallet.
type ModeState struct {
	Epoch                       int64
	Active, Prepared, Committed string
	Frozen                      bool
}

func (m *Manager) modeAllows(a wire.Authority) bool {
	p := a.Permit
	v := m.data.Modes[a.Scope.Owner.Key()]
	if v.Frozen || p.ModeEpoch < m.data.ModeEpoch {
		return false
	}
	if v.Epoch == 0 {
		return p.ModeEpoch == m.data.ModeEpoch
	}
	return p.ModeEpoch == v.Epoch && (p.Mode == wire.Candidate || v.Active == "" || p.Mode == v.Active)
}

// changeMode is called with the state lock held. All scopes of the owner
// on this node transition in a single snapshot, including older drains.
// The negative floor must already be durable and every physical stop must
// have been read back. Neither a prepare nor a commit permits a restart.
func (m *Manager) changeMode(x wire.ResourceCommand) (wire.Applied, error) {
	r := wire.Applied{Scope: x.Scope, Step: x.Step}
	owner := x.Scope.Owner.Key()
	req := *x.Mode
	digest := wire.Fingerprint("mode", []any{x.Step.OpID, req})
	v := m.data.Modes[owner]
	epoch := max(m.data.ModeEpoch, v.Epoch)
	seen := make(map[string]bool, len(req.Members))
	for _, s := range req.Members {
		key := s.Key()
		p, ok := m.data.Bundles[key]
		if !ok || p.Command.Scope.ConfigDigest != s.ConfigDigest || p.Command.Scope.Object != s.Object {
			return r, wire.ErrReconcile
		}
		seen[key] = true
		if p.Retired {
			continue
		}
		cur, known := m.data.Records[key]
		if known && cur.Authority.Scope.Key() != key {
			return r, wire.ErrReconcile
		}
		// Paused replacements are prepared and negatively acknowledged
		// before ever getting a positive record. Require the physical
		// stop proof even on the return trip for these members.
		if req.To == wire.Online || !known {
			neg := m.data.Restrictions[key]
			proof, found := m.data.Stops[key]
			if !found || !neg.Valid() || proof.Scope != neg.Scope || proof.Step != neg.Step || proof.AppliedRev != neg.DenyRev || proof.Result != "BLOCKED" || proof.Proof == "" || (known && !cur.Stopped) || neg.DenyRev < req.Fence || neg.Scope.Key() != key {
				return r, wire.ErrReconcile
			}
		}
	}
	for key, p := range m.data.Bundles {
		if p.Command.Scope.Owner.Key() == owner && !p.Retired && !seen[key] {
			return r, wire.ErrConflict
		}
	}
	switch x.Step.Action {
	case wire.PrepareMode:
		if epoch >= req.Epoch || v.Frozen || v.Prepared != "" {
			return r, wire.ErrRestricted
		}
		v.Prepared = digest
		v.Frozen = req.To == wire.Online
	case wire.CommitMode:
		if epoch >= req.Epoch || v.Prepared != digest || v.Frozen != (req.To == wire.Online) {
			return r, wire.ErrRestricted
		}
		v.Epoch, v.Active, v.Prepared, v.Committed = req.Epoch, req.To, "", digest
	case wire.ReleaseMode:
		if !v.Frozen || epoch != req.Epoch || v.Active != wire.Online || v.Committed != digest {
			return r, wire.ErrRestricted
		}
		v.Frozen = false
	default:
		return r, wire.ErrInvalid
	}
	proof := req.Proof(x.Step.Action)
	r.Details = &wire.ResourceProof{Mode: &proof}
	r.Proof = wire.Fingerprint("mode-result", []any{x.Step, proof})
	r.AppliedRev = x.Step.TargetRev
	r.Result = "DONE"
	if err := m.remember(r); err != nil {
		return r, err
	}
	if m.data.Modes == nil {
		m.data.Modes = map[string]ModeState{}
	}
	m.data.Modes[owner] = v
	m.owner(owner)
	return r, m.persist()
}

// Newly participating sites have no old writer. Only a full candidate for
// a previously unused owner can adopt a mode epoch without a local handoff.
func (m *Manager) adoptMode(a wire.Authority, full bool) {
	o := a.Scope.Owner.Key()
	v := m.data.Modes[o]
	p := a.Permit
	if v.Frozen || v.Prepared != "" || !full || p.Mode != wire.Candidate || p.ModeEpoch <= max(m.data.ModeEpoch, v.Epoch) {
		return
	}
	for k, r := range m.data.Records {
		if r.Authority.Scope.Owner == a.Scope.Owner && !m.data.Bundles[k].Retired {
			return
		}
	}
	if m.data.Modes == nil {
		m.data.Modes = map[string]ModeState{}
	}
	m.data.Modes[o] = ModeState{Epoch: p.ModeEpoch}
	m.owner(o)
}
