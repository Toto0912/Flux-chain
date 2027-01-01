package billing

import wire "github.com/Toto0912/Flux-chain/shared/protocol"

type ObservedCut struct {
	Meter wire.Meter
	Point wire.ClearPoint
}

// Revalidate observations under the same locks as the reset itself.
// A stream may have advanced, been replaced, or changed its reset generation
// since we requested the counters. Unconfirmed samples keep the usual
// attribution and review path, never a guessed position.
func (l *Ledger) saveClearPoints(kind string, previous wire.Period, cuts []ObservedCut) error {
	for _, v := range cuts {
		p, m := v.Point, v.Meter
		who := p.User
		if kind == Grant {
			who = p.Grant
		}
		if !who.Same(previous) || m.Stream != p.Stream || m.BindingID != p.BindingID || !p.Overlaps(previous.PeriodID, l.Now.UnixMilli()) {
			continue
		}
		key := m.Stream.Key()
		r, e := lookup(l.Ctx, l.Tx, "SELECT * FROM meter_stream WHERE stream_key=? FOR UPDATE", key)
		if e != nil {
			return e
		}
		if r == nil || !matches(r, m) || r.I(kind+"_id") != previous.SubjectID || r.I("last_end") > p.At || r.S("state") != "active" && r.S("state") != "draining" {
			continue
		}
		pos, e := position(r, "raw")
		if e != nil {
			return e
		}
		if !p.Raw.Covers(pos) {
			continue
		}
		if e = saveCut(l.Ctx, l.Tx, key, kind, previous.SubjectID, previous.PeriodID, previous.ResetEpoch+1, p.Raw, p.At); e != nil {
			return e
		}
	}
	return nil
}
