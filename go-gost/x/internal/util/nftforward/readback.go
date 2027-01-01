package nftforward

import "fmt"

// verify compares one resource with its current local plan. Connection history
// cannot establish the destination selected for new traffic.
func (s InspectSnapshot) verify(pi PersistedItem, requireLease bool) (target, reason string) {
	return s.verifyBinding(pi, requireLease, false)
}

// A missing key on an otherwise intact current generation can be restored
// under a new decision. Never treat a conflicting value as an absent key.
func (s InspectSnapshot) verifyBinding(pi PersistedItem, requireLease, allowAbsent bool) (target, reason string) {
	return s.verifyState(pi, requireLease, allowAbsent, false)
}
func (s InspectSnapshot) verifyState(pi PersistedItem, requireLease, allowAbsent, frozen bool) (target, reason string) {
	it, tok := pi.Item, pi.Token
	if it.Transport == "tcp" && !it.Paused && s.ProtocolMismatch[it.Family] {
		return "", "PROTOCOL_GUARD_UNCONFIRMED"
	}
	if !s.TokensPresent[tok] {
		return "", "COUNTER_OR_TOKEN_ABSENT"
	}
	if frozen {
		if !s.FencedTokens[tok] || s.LeasedTokens[tok] {
			return "", "ARCHIVE_NOT_FENCED"
		}
	} else if !it.Paused {
		if s.FencedTokens[tok] {
			return "", "STILL_FENCED_IN_KERNEL"
		}
		if requireLease && !s.LeasedTokens[tok] {
			return "", "LEASE_NOT_PRESENT"
		}
	}
	if !s.StructuredReadback {
		return "", "UNSTRUCTURED_READBACK"
	}
	if !s.BaseChainsOK {
		return "", "BASE_CHAINS_INCOMPLETE"
	}
	if reading, ok := s.Counters[tok]; !ok || !reading.Present {
		return "", "COUNTER_INCOMPLETE"
	}
	if s.AcctMapped[tok] != 3 {
		return "", "ACCT_MAP_INCOMPLETE"
	}

	enforce := it.Role == "relay" || it.Role == "exit"
	if s.PeerEnforced[tok] != enforce {
		return "", "PEER_POLICY_MISMATCH"
	}
	if enforce {
		peers := map[string]bool{}
		for _, ip := range it.AllowedPeers {
			peers[NormalizeAddr(ip)] = true
		}
		if len(peers) == 0 || len(peers) != len(s.PeerAllow[tok]) {
			return "", "PEER_SET_MISMATCH"
		}
		for ip := range peers {
			if !s.PeerAllow[tok][ip] {
				return "", "PEER_SET_MISMATCH"
			}
		}
	}
	ip := NormalizeAddr(it.Listen.IP)
	proto := byte(17)
	if it.Transport == "tcp" {
		proto = 6
	}
	var managed bool
	var ingress uint16
	var mark string
	if ip == "" || ip == "0.0.0.0" || ip == "::" {
		key := IngressAnyKey{Family: it.Family, Proto: proto, Port: uint16(it.Listen.Port)}
		managed, ingress, mark = s.ManagedAny[key], s.IngressAny[key], s.MarkAny[key]
	} else {
		key := IngressKey{Family: it.Family, IP: ip, Proto: proto, Port: uint16(it.Listen.Port)}
		managed, ingress, mark = s.ManagedIP[key], s.IngressIP[key], s.MarkIP[key]
	}
	if pi.Yielded {
		if !it.Paused || !s.FencedTokens[tok] || s.LeasedTokens[tok] || managed || ingress != 0 || mark != "" {
			return "", "KERNEL_HANDOFF_UNCONFIRMED"
		}
		return "", ""
	}
	if !managed {
		return "", "MANAGED_KEY_ABSENT"
	}
	if it.Paused {
		if !s.FencedTokens[tok] || s.LeasedTokens[tok] {
			return "", "INACTIVE_FENCE_MISMATCH"
		}
		// A fast fence may retain the ingress key until the next full apply.
		if pi.State == "paused" {
			return "", ""
		}
	}
	targets := activeTargets(it)
	if it.Paused || it.Draining || len(targets) == 0 {
		if ingress == tok || mark == fmt.Sprintf("m_%d", tok) {
			return "", "INACTIVE_ITEM_STILL_IN_INGRESS"
		}
		return "", ""
	}
	if ingress != tok && !(allowAbsent && ingress == 0) {
		return "", "INGRESS_MAP_MISMATCH"
	}
	if mark != fmt.Sprintf("m_%d", tok) && !(allowAbsent && mark == "") {
		return "", "MARK_VMAP_MISMATCH"
	}
	if len(targets) > 1 && (it.Strategy == "round" || it.Strategy == "rand") {
		target = expectedPoolChainName(tok, it.Strategy, targets)
		if _, single := s.DNATSingle[tok]; single || s.PoolTargetChain[tok] != target {
			return "", "POOL_TARGET_MISMATCH"
		}
	} else {
		dst, ok := s.DNATSingle[tok]
		if !ok || s.PoolTargetChain[tok] != "" || NormalizeAddr(dst.IP) != NormalizeAddr(targets[0].IP) || dst.Port != targets[0].Port {
			return "", "DNAT_TARGET_MISMATCH"
		}
		target = fmt.Sprintf("%s:%d", dst.IP, dst.Port)
	}
	if want := NormalizeAddr(it.SNAT); want != "" {
		if s.SNAT[tok] != want {
			return "", "SNAT_MISMATCH"
		}
	} else if !s.Masq[tok] {
		return "", "MASQ_MISMATCH"
	}
	return target, ""
}
