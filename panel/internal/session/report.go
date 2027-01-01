package session

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"io"
	"net/http"
	"time"
)

func (h *Hub) report(w http.ResponseWriter, r *http.Request) {
	id, _, err := h.auth(r)
	p := h.get(id.ID)
	if err != nil || p == nil || !p.info.Active || p.generation != id.Generation || wire.Single(r.Header, wire.SessionHeader) != p.info.ID || h.hooks.Report == nil {
		http.Error(w, "no current session", 401)
		return
	}
	limit := int64(wire.SettleLimit)
	if r.URL.Path == wire.Config {
		limit = 16 << 20
	}
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	var report wire.Report
	if err != nil || wire.Unseal(p.cipher, b, int(limit), &report) != nil || report.Validate(p.info.ID, r.URL.Path) != nil || report.ID != wire.Single(r.Header, wire.RequestHeader) {
		http.Error(w, "invalid report", 400)
		return
	}
	if !p.onceID(report.ID) || h.get(id.ID) != p {
		http.Error(w, "unconfirmed delivery", 409)
		return
	}
	res := h.hooks.Report(r.Context(), p.info, report)
	if res.Status == 0 {
		res.Status = 500
	}
	w.Header().Set(wire.ProtocolHeader, wire.Version)
	w.Header().Set(wire.RequestHeader, report.ID)
	w.Header().Set(wire.SessionHeader, p.info.ID)
	if res.RolledBack && res.Status == 409 {
		w.Header().Set("X-FluxChain-Accounting", "rolled-back")
	}
	if r.URL.Path == wire.Settle {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(res.Status)
	_, _ = w.Write(res.Body)
}
func (p *peer) onceID(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.seen[id]; ok {
		return false
	}
	now := time.Now()
	if len(p.seen) >= p.cleanAt {
		for k, until := range p.seen {
			if now.After(until) {
				delete(p.seen, k)
			}
		}
		p.cleanAt = len(p.seen) + 1024
	}
	if len(p.seen) >= 131072 {
		return false
	}
	p.seen[id] = now.Add(2 * wire.Window)
	return true
}
