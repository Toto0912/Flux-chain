package gost

type UpdateChainRequest struct {
	Chain string      `json:"chain"`
	Data  ChainConfig `json:"data"`
}

type DeleteChainRequest struct {
	Chain string `json:"chain"`
}

type DeleteAutherRequest struct {
	Auther string `json:"auther"`
}

type UpdateLimiterRequest struct {
	Limiter string        `json:"limiter"`
	Data    LimiterConfig `json:"data"`
}

type DeleteLimiterRequest struct {
	Limiter string `json:"limiter"`
}

type HealthSample struct {
	Target       string   `json:"target,omitempty"`
	ProbeAddress string   `json:"probeAddress"`
	Available    bool     `json:"available"`
	LatencyMs    *float64 `json:"latencyMs,omitempty"`
	Error        string   `json:"error,omitempty"`
}

type HealthSnapshot struct {
	LastProbeAt    int64          `json:"lastProbeAt"`
	AllUnavailable bool           `json:"allUnavailable"`
	SelectedTarget string         `json:"selectedTarget,omitempty"`
	Targets        []HealthSample `json:"targets"`
	Egress         *HealthSample  `json:"egress,omitempty"`
}
