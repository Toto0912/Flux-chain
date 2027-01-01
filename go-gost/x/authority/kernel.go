package authority

import wire "github.com/Toto0912/Flux-chain/shared/protocol"

// Read the durable owner and mode again while the coordinator owns the
// kernel writer lock. A dispatch in progress or a superseded step cannot
// lengthen the grant committed by its successor.
func (m *Manager) KernelPermits(yield func(wire.Scope, wire.KernelPair, string, int64)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.disk.failed || m.disk.run.Sealed {
		return
	}
	at := m.Clock()
	for key := range m.data.Records {
		if s, k, cmd, end := m.kernelPermitLocked(key, at); end > at {
			yield(s, k, cmd, end)
		}
	}
}

func (m *Manager) kernelPermitLocked(key string, at int64) (s wire.Scope, k wire.KernelPair, cmd string, end int64) {
	if m.disk.failed || m.disk.run.Sealed {
		return
	}
	r, ok := m.data.Records[key]
	if !ok {
		return
	}
	a := r.Authority
	s = a.Scope
	if s.Object.Engine != "nftables" || a.Permit.Mode != wire.Autonomous || !a.Permit.Committed || !m.modeAllows(a) || !r.Eligible(at, m.data.Floors[s.Owner.Key()], false) {
		return
	}
	p := m.data.Bundles[key]
	if p.Command.Bundle == nil || p.Command.Bundle.Kernel == nil || p.Retired || p.Hold != "" || p.Updating != nil {
		return
	}
	return s, *p.Command.Bundle.Kernel, a.Step.CommandID, wire.Earliest(stopAt(r, m.data.Wallets[a.Permit.UserID]), p.DrainUntil)
}

// DNS can change only the destinations of the exact pair admitted to
// autonomous operation. Recheck after resolving and again at commit.
func (m *Manager) DomainPermit(key, step, id string, token uint16) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	at := m.Clock()
	_, k, cmd, end := m.kernelPermitLocked(key, at)
	if cmd == "" || step != cmd || end <= at+1000 {
		return false
	}
	for _, v := range k.Items {
		if v.ResourceID == id && v.Token == token {
			return true
		}
	}
	return false
}
