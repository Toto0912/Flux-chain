package protocol

// Evidence relates to a single immutable physical generation. A permit or
// a new listener with the same name is never a proof of cleanup.
type PhysicalRelease struct {
	Stream            StreamKey `json:"stream"`
	BindingID         string    `json:"bindingId"`
	ResourceID        string    `json:"resourceId"`
	Generation        int64     `json:"generation"`
	StepID            string    `json:"stepId"`
	At                int64     `json:"at"`
	Preserved         bool      `json:"preserved"`
	Revoked           bool      `json:"revoked"`
	Stopped           bool      `json:"stopped"`
	Drained           bool      `json:"drained"`
	KernelClear       bool      `json:"kernelClear"`
	Exclusive         bool      `json:"exclusive"`
	ReservedElsewhere bool      `json:"reservedElsewhere"`
	Pending           bool      `json:"pending"`
}

func (p PhysicalRelease) For(m Meter) bool {
	return m.Valid() && p.Stream == m.Stream && p.BindingID == m.BindingID && p.ResourceID == m.ResourceID && p.Generation == m.Generation && p.StepID != "" && p.At > 0 && p.Preserved && p.Revoked && p.Stopped && p.Drained && p.KernelClear && p.Exclusive && !p.ReservedElsewhere && !p.Pending
}

type Continuity struct {
	Stream     StreamKey `json:"stream"`
	BindingID  string    `json:"bindingId"`
	ResourceID string    `json:"resourceId"`
	Generation int64     `json:"generation"`
	OriginRef  string    `json:"originRef"`
	Trusted    Position  `json:"trusted"`
	Reported   Position  `json:"reported"`
	At         int64     `json:"at"`
	Evidence   string    `json:"evidence"`
	Source     string    `json:"source"`
}

func (p Continuity) For(m Meter, g MeterGap) bool {
	return m.Valid() && p.Stream == m.Stream && p.BindingID == m.BindingID && p.ResourceID == m.ResourceID && p.Generation == m.Generation && p.OriginRef == m.OriginRef && p.Trusted == g.LastTrusted && p.Reported.Covers(p.Trusted) && p.At >= g.LastAt && p.Evidence != "" && (p.Source == "retained-counter" || p.Source == "original-checkpoint" || p.Source == "confirmed-receipt")
}
