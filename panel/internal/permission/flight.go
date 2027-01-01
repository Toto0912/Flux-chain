package permission

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"sync"
)

// This covers the gap between reading the DB window and completion of
// transport. The mutex is not held while doing SQL, RPC or taking a lock
// in the business transaction. Durable pending rows survive process loss.
type transmissions struct {
	mu       sync.Mutex
	users    map[*use]bool
	barriers map[wire.Site]wire.Manifest
}
type use struct {
	site  wire.Site
	hold  wire.Manifest
	items []wire.Applied
}

func (u *use) intersects(m wire.Manifest) bool {
	for _, x := range u.items {
		if m.Check(x.Scope, x.Step, 0) != wire.Executable {
			return true
		}
	}
	return false
}
func (t *transmissions) begin(u *use) func() {
	t.mu.Lock()
	defer t.mu.Unlock()
	u.hold = t.barriers[u.site]
	if t.users == nil {
		t.users = map[*use]bool{}
	}
	t.users[u] = true
	return func() { t.mu.Lock(); delete(t.users, u); t.mu.Unlock() }
}
func (t *transmissions) fence(m wire.Manifest) (func(), error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for u := range t.users {
		if u.site == m.Site && u.intersects(m) {
			return nil, wire.ErrReconcile
		}
	}
	if t.barriers == nil {
		t.barriers = map[wire.Site]wire.Manifest{}
	}
	if _, ok := t.barriers[m.Site]; ok {
		return nil, wire.ErrReconcile
	}
	t.barriers[m.Site] = m
	return func() { t.mu.Lock(); delete(t.barriers, m.Site); t.mu.Unlock() }, nil
}
