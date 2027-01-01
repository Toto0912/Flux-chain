package protocol

// A missing timing is different from an actual zero-duration observation.
// Validate the scope of both ticket and measurement before accepting either.
type SegmentReply struct {
	ChainID         int64    `json:"chainId"`
	DeploymentID    string   `json:"deploymentId"`
	RoundID         string   `json:"roundId"`
	EdgeID          string   `json:"edgeId"`
	Ticket          string   `json:"ticket,omitempty"`
	State           string   `json:"state,omitempty"`
	Phase           string   `json:"phase,omitempty"`
	LatencyMS       *float64 `json:"latencyMs,omitempty"`
	Reused          *bool    `json:"reused,omitempty"`
	Reason          string   `json:"reason,omitempty"`
	AddressVersion  uint64   `json:"addressVersion,omitempty"`
	AddressVersions []uint64 `json:"addressVersions,omitempty"`
}

func (r SegmentReply) Matches(c SegmentCommand) bool {
	return r.ChainID == c.ChainID && r.EdgeID == c.EdgeID && r.RoundID == c.RoundID && r.DeploymentID == c.DeploymentID
}

type ProbeReply struct {
	Success      *bool    `json:"success"`
	DataFailure  bool     `json:"dataFailure,omitempty"`
	Inconclusive bool     `json:"inconclusive,omitempty"`
	Latency      *float64 `json:"latencyMs,omitempty"`
	Average      *float64 `json:"averageTime,omitempty"`
}
