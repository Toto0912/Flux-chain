package protocol

// PriceChange carries only the requested terms. The node supplies the actual
// position when it serializes the change with samples and draining.
type PriceChange struct {
	Stream     StreamKey `json:"stream"`
	BindingID  string    `json:"bindingId"`
	CommandID  string    `json:"commandId"`
	Previous   int64     `json:"previous"`
	PricingRev int64     `json:"pricingRev"`
	Ratio      string    `json:"ratio"`
	FlowMode   int64     `json:"flowMode"`
}
type PricePoint struct {
	Change PriceChange `json:"change"`
	At     int64       `json:"at"`
	Base   Position    `json:"base"`
}
type DrainPoint struct {
	Stream     StreamKey `json:"stream"`
	BindingID  string    `json:"bindingId"`
	StepID     string    `json:"stepId"`
	PricingRev int64     `json:"pricingRev"`
	At         int64     `json:"at"`
	Raw        Position  `json:"raw"`
}
type MeterGap struct {
	Stream      StreamKey `json:"stream"`
	BindingID   string    `json:"bindingId"`
	LastTrusted Position  `json:"lastTrusted"`
	LastAt      int64     `json:"lastAt"`
	LastACK     int64     `json:"lastACK"`
	Missing     string    `json:"missing"`
	Available   string    `json:"available"`
	Permanent   bool      `json:"permanent"`
	Reason      string    `json:"reason"`
}

func (c PriceChange) Valid() bool {
	return c.Stream.Valid() && c.BindingID != "" && c.CommandID != "" && c.Previous > 0 && c.PricingRev == c.Previous+1 && c.Price(Position{}).Valid()
}
func (c PriceChange) Price(base Position) Price {
	return Price{PricingRev: c.PricingRev, Ratio: c.Ratio, FlowMode: c.FlowMode, Base: base}
}
