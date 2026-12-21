package nftforward

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"
)

type mapAddrSet = map[netip.Addr]bool
type dnsKey struct {
	family int
	name   string
}
type dnsAnswer struct {
	ips    []netip.Addr
	reason string
}
type dnsLookup interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

var domainResolver = &net.Resolver{PreferGo: true}

// Hostnames never inherit a host search suffix. Keep v1.2.6 IP spellings,
// including IPv4-mapped literals, out of the dynamic part of the digest.
func domainName(raw string) string {
	name := strings.ToLower(strings.TrimSuffix(raw, "."))
	if name == "" || len(name) > 253 || name == "localhost" || strings.HasSuffix(name, ".localhost") {
		return ""
	}
	alpha := false
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return ""
		}
		for _, r := range label {
			switch {
			case 'a' <= r && r <= 'z':
				alpha = true
			case '0' <= r && r <= '9', r == '-':
			default:
				return ""
			}
		}
	}
	if !alpha {
		return ""
	}
	return name
}

func echoAddress(it PlanItem, i int) (string, int) {
	h := it.TargetHealth
	if h != nil && h.UDPMode == "echo" && i < len(h.UDPTargets) && h.UDPTargets[i] != "" {
		name, raw, err := net.SplitHostPort(h.UDPTargets[i])
		port, e := strconv.Atoi(raw)
		if err == nil && e == nil && port > 0 && port <= 65535 {
			return name, port
		}
	}
	return "", 0
}

func domainItem(it PlanItem) bool {
	if it.DomainBase != "" && it.Role == "exit" {
		return true
	}
	for i, t := range it.Targets {
		if domainName(t.Host) != "" {
			return true
		}
		if name, _ := echoAddress(it, i); domainName(name) != "" {
			return true
		}
	}
	return false
}

func queryDNS(ctx context.Context, res dnsLookup, k dnsKey) dnsAnswer {
	if ctx.Err() != nil {
		return dnsAnswer{reason: "BUDGET_EXHAUSTED"}
	}
	q, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ips, err := res.LookupNetIP(q, "ip"+strconv.Itoa(k.family), k.name+".")
	if err != nil {
		var e *net.DNSError
		switch {
		case ctx.Err() != nil:
			return dnsAnswer{reason: "BUDGET_EXHAUSTED"}
		case errors.Is(err, context.DeadlineExceeded) || errors.As(err, &e) && e.IsTimeout:
			return dnsAnswer{reason: "TIMEOUT"}
		case errors.As(err, &e) && e.IsNotFound:
			return dnsAnswer{reason: "NOT_FOUND"}
		default:
			return dnsAnswer{reason: "LOOKUP_FAILED"}
		}
	}
	if len(ips) == 0 {
		return dnsAnswer{reason: "NO_ADDRESS"}
	}
	return dnsAnswer{ips: ips}
}

func resolveNames(ctx context.Context, resolver dnsLookup, groups []domainGroup) map[dnsKey]dnsAnswer {
	if resolver == nil {
		resolver = domainResolver
	}
	answers := make(map[dnsKey]dnsAnswer)
	for _, g := range groups {
		if !g.lookup {
			continue
		}
		for i, t := range g.pair[0].Item.Targets {
			other, _ := echoAddress(g.pair[0].Item, i)
			for _, host := range []string{t.Host, other} {
				if key := domainName(host); key != "" {
					answers[dnsKey{g.pair[0].Item.Family, key}] = dnsAnswer{}
				}
			}
		}
	}
	jobs := make(chan dnsKey, len(answers))
	for k := range answers {
		jobs <- k
	}
	close(jobs)
	var wg sync.WaitGroup
	var mu sync.Mutex
	for range min(len(answers), 8) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range jobs {
				a := queryDNS(ctx, resolver, k)
				mu.Lock()
				answers[k] = a
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return answers
}

type endpointFilter struct {
	family     int
	local      map[netip.Addr]bool
	listenPort int
	blocked    map[netip.AddrPort]bool
}

func localIPs() (map[netip.Addr]bool, error) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	result := make(map[netip.Addr]bool)
	for _, raw := range addrs {
		if prefix, e := netip.ParsePrefix(raw.String()); e == nil {
			result[prefix.Addr().Unmap()] = true
		}
	}
	if len(result) == 0 {
		return nil, errors.New("interface addresses unavailable")
	}
	return result, nil
}

func newFilter(pair [2]PersistedItem, guard LoopGuard, local map[netip.Addr]bool) endpointFilter {
	f := endpointFilter{pair[0].Item.Family, local, pair[0].Item.Listen.Port, make(map[netip.AddrPort]bool)}
	for _, pi := range pair {
		if ip, e := netip.ParseAddr(NormalizeAddr(pi.Item.Listen.IP)); e == nil {
			f.blocked[netip.AddrPortFrom(ip.Unmap(), uint16(pi.Item.Listen.Port))] = true
		}
	}
	for _, ep := range guard.Endpoints {
		if ip, e := netip.ParseAddr(ep.IP); e == nil {
			f.blocked[netip.AddrPortFrom(ip.Unmap(), uint16(ep.Port))] = true
		}
	}
	return f
}

func (f endpointFilter) allows(ip netip.Addr, port int) bool {
	if !ip.IsValid() || ip.Zone() != "" || port < 1 || port > 65535 {
		return false
	}
	ip = ip.Unmap()
	return ip.Is4() == (f.family == 4) && !isForbiddenEndpointAddr(ip) &&
		!(ip.Is4() && (ip.As4()[0] == 0 || ip.As4()[0] == 255)) &&
		!(port == f.listenPort && f.local[ip]) && !f.blocked[netip.AddrPortFrom(ip, uint16(port))]
}

func (f endpointFilter) accepts(raw string, port int) bool {
	ip, e := netip.ParseAddr(raw)
	return e == nil && f.allows(ip, port)
}

func (f endpointFilter) first(ans dnsAnswer, port int) (string, string) {
	if ans.reason != "" {
		return "", ans.reason
	}
	reason := "FAMILY_MISMATCH"
	for _, raw := range ans.ips {
		if f.allows(raw, port) {
			return raw.Unmap().String(), ""
		}
		if raw.IsValid() && raw.Unmap().Is4() == (f.family == 4) {
			reason = "POLICY_REJECTED"
		}
	}
	return "", reason
}

func wireTargetCheck(it PlanItem) error {
	if it.DomainEchoPort < 0 || it.DomainEchoPort > 65535 || it.DomainBase != "" && (it.Role != "exit" || len(it.DomainBase) > 128) {
		return errors.New("invalid domain probe configuration")
	}
	for _, t := range it.Targets {
		if host := domainName(t.Host); host != "" {
			if host != t.Host || t.IP != "" || t.Healthy != nil || t.TargetID == "" || (it.Role != "exit" && it.Role != "forward") || it.Next != nil {
				return fmt.Errorf("invalid DNS target configuration for %s", it.ResourceID)
			}
		} else if t.Host != "" {
			// Legacy fixed targets may use a different presentation of the same literal.
			h, e := netip.ParseAddr(t.Host)
			ip, e2 := netip.ParseAddr(t.IP)
			if e != nil || e2 != nil || h.Zone() != "" || h.Unmap() != ip.Unmap() {
				return errors.New("target host must match literal address")
			}
		}
	}
	return nil
}
