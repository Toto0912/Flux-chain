package httpapi

import (
	"crypto/sha256"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"time"
)

// Admission is process-local. The packaged proxy additionally limits actual
// peer addresses. Never use an arbitrary X-Forwarded-For value for admission.
type admission struct {
	mu        sync.Mutex
	active    int
	nextSweep time.Time
	counts    map[string]quotaWindow
}
type quotaWindow struct {
	until time.Time
	count int
}

func (a *admission) enter() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.active >= 8 {
		return false
	}
	a.active++
	return true
}
func (a *admission) leave() { a.mu.Lock(); a.active--; a.mu.Unlock() }
func (a *admission) permit(key string, limit int, duration time.Duration) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	if a.counts == nil {
		a.counts = make(map[string]quotaWindow)
	}
	if !a.nextSweep.After(now) {
		for k, w := range a.counts {
			if !now.Before(w.until) {
				delete(a.counts, k)
			}
		}
		a.nextSweep = now.Add(10 * time.Second)
	}
	w, ok := a.counts[key]
	if !ok && len(a.counts) >= 8192 {
		return false
	}
	if !now.Before(w.until) {
		w = quotaWindow{until: now.Add(duration)}
	}
	if w.count >= limit {
		return false
	}
	w.count++
	a.counts[key] = w
	return true
}
func loginKey(name string) string {
	return fmt.Sprintf("login/%x", sha256.Sum256([]byte(strings.ToLower(strings.TrimSpace(name)))))
}
func busyAuth() Result { return Reply(429, "请求过于频繁，请稍后重试", nil) }

func (a *admission) peer(addr, path string) bool {
	// Private sources can represent the packaged proxy or a trusted LAN.
	// The proxy has its own per-peer rate limit. The app also caps direct
	// public clients on the published backend port.
	peer, err := netip.ParseAddrPort(addr)
	if err != nil {
		return true
	}
	ip := peer.Addr().Unmap()
	if ip.IsPrivate() || ip.IsLoopback() {
		return true
	}
	return a.permit("peer/"+ip.String()+"/"+path, 60, time.Minute)
}
