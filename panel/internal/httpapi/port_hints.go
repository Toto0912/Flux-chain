package httpapi

import (
	"strings"
	"sync"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const portHintTTL = 5 * time.Minute
const maxPortHints = 4096

// These are short-lived allocation hints. They never reserve a port or
// authorize a listener. Explicit ports still go through normal validation.
type bindKey struct {
	site          wire.Site
	host, network string
	port          int64
}
type portHints struct {
	mu      sync.Mutex
	expires map[bindKey]time.Time
}

func (h *portHints) remember(k bindKey, now time.Time) {
	if k.port == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.expires == nil {
		h.expires = make(map[bindKey]time.Time)
	}
	if _, known := h.expires[k]; !known && len(h.expires) >= maxPortHints {
		var first bindKey
		for key, until := range h.expires {
			if first.port == 0 || until.Before(h.expires[first]) {
				first = key
			}
		}
		delete(h.expires, first)
	}
	h.expires[k] = now.Add(portHintTTL)
}

func entryHost(tunnel Row, network string) string {
	return strings.Trim(tunnel.S(network+"_listen_addr"), "[]")
}

func (h *portHints) avoid(s forwardSpec, entry, exit wire.Site, now time.Time) occupied {
	h.mu.Lock()
	defer h.mu.Unlock()
	u := occupied{}
	for k, until := range h.expires {
		if !until.After(now) {
			delete(h.expires, k)
			continue
		}
		if k.site == entry && k.host == entryHost(s.Tunnel, k.network) ||
			s.dual() && k.site == exit && k.host == "" && k.network == wire.ListenNetwork(s.Tunnel.S("protocol")) {
			u.add(k.site.NodeID, k.port)
		}
	}
	return u
}

func (a *App) avoidBinds(s forwardSpec) occupied {
	entry, _, _ := a.permissions.Connected(s.Entry.I("id"))
	var exit wire.Site
	if s.dual() {
		exit, _, _ = a.permissions.Connected(s.Exit.I("id"))
	}
	return a.portHints.avoid(s, entry, exit, time.Now())
}
