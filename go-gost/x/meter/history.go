package meter

import (
	"maps"
	"math"
	"slices"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const keepCoveredOrigins = 2

// Called under the book lock, only after the wallet and any debt releases
// succeeded. A wallet ahead of the durable ACK is not evidence for this cut.
// Mark a count as well as checking both counters. A later replacement can
// have exactly the same logical position.
func (v *stream) markOrigins(c wire.Cursor) {
	if len(v.Origins) == v.coveredOrigins || v.Meter.Engine != "nftables" ||
		v.Gap != nil || len(v.Confirmed) != 0 || c.Seq <= 0 || c != v.Cursor || c.Stream != v.Meter.Stream {
		return
	}
	a := v.Last
	if a == nil || a.Stream != c.Stream || a.Seq != c.Seq || a.Digest != c.Digest ||
		a.RawEnd != c.Raw || a.StreamFinal != c.Final || !c.Charged.Covers(a.Charged) {
		return
	}
	for v.coveredOrigins < len(v.Origins) {
		i := v.coveredOrigins
		o := v.Origins[i]
		if !c.Raw.Covers(o.Raw) || o.At > v.At || (i > 0 && (!o.Raw.Covers(v.Origins[i-1].Raw) || o.At < v.Origins[i-1].At)) {
			break
		}
		v.coveredOrigins++
	}
}

// Samples are appended with the last rate index and consumed from the
// front. Verify that the grouping and the frozen prefix still describe
// those exact samples before relying on their order to remove a prefix.
func (v *stream) validRateRefs() bool {
	if len(v.Rates) == 0 || v.Rates[len(v.Rates)-1] != v.Terms {
		return false
	}
	i, previous := 0, -1
	for _, g := range v.Buckets {
		if g.Count <= 0 || g.Count > len(v.Pending)-i || g.Terms < 0 || g.Terms >= len(v.Rates) || g.Terms < previous {
			return false
		}
		previous = g.Terms
		var charged uint64
		for _, p := range v.Pending[i : i+g.Count] {
			if p.Terms != g.Terms {
				return false
			}
			charged += min(math.MaxUint64-charged, p.Amount.Total())
		}
		if charged != g.Charged {
			return false
		}
		i += g.Count
	}
	if i != len(v.Pending) {
		return false
	}
	p := v.Out
	if p == nil {
		return true
	}
	t := v.Terms
	if len(p.Samples) > 0 {
		if len(v.Buckets) == 0 || len(p.Samples) != v.Buckets[0].Count {
			return false
		}
		t = v.Rates[v.Buckets[0].Terms]
		for i, s := range p.Samples {
			if s != v.Pending[i].Sample {
				return false
			}
		}
	}
	return p.Price == t.Price && p.PolicyEpoch == t.PolicyEpoch && p.UserPeriod == t.User &&
		(p.GrantPeriod == nil && t.Grant.SubjectID == 0 || p.GrantPeriod != nil && *p.GrantPeriod == t.Grant)
}

// Keep a suffix, including unreferenced intermediate terms. Index equality
// defines packet boundaries even when two non-adjacent prices look alike.
func (v *stream) trimRates(first int) {
	v.Rates = slices.Clone(v.Rates[first:])
	v.Pending = slices.Clone(v.Pending)
	v.Buckets = slices.Clone(v.Buckets)
	for i := range v.Pending {
		v.Pending[i].Terms -= first
	}
	for i := range v.Buckets {
		v.Buckets[i].Terms -= first
	}
}

// Build a copy-on-write candidate. Until the manifest is durable, the
// running book and the old WAL must agree, even if the write fails.
func (b *Book) checkpointCandidate() checkpoint {
	cp := b.checkpoint
	copied := false
	for key, v := range b.Streams {
		if v.Gap != nil || b.failed[key] != nil || v.Carry != (wire.Position{}) {
			continue
		}
		trim := v.coveredOrigins - keepCoveredOrigins
		// check has established that indices are ordered and both lists agree.
		first := len(v.Rates) - 1
		if len(v.Pending) > 0 {
			first = v.Pending[0].Terms
		}
		if trim <= 0 && first == 0 {
			continue
		}
		next := *v
		if trim > 0 {
			next.Origins = slices.Clone(v.Origins[trim:])
			next.coveredOrigins = keepCoveredOrigins
		}
		if first > 0 {
			next.trimRates(first)
			if !next.validRateRefs() {
				continue // Keep the verified original if a remapped reference disagrees.
			}
		}
		if !copied {
			cp.Streams = maps.Clone(cp.Streams)
			copied = true
		}
		cp.Streams[key] = &next
	}
	return cp
}
