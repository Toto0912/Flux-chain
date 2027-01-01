package protocol

// MeterOverview is read-only. No field in this report acknowledges a packet,
// advances a cursor or renews an authority. Separate from public system
// information because even aggregate allowance figures are private.
type MeterOverview struct {
	At      int64           `json:"at"`
	Samples []AccountSample `json:"samples"`
}
type AccountSample struct {
	UserCharged       uint64 `json:"userCharged,string"`
	RestrictedCharged uint64 `json:"restrictedCharged,string"`
	UserID            int64  `json:"userId"`
	GrantID           int64  `json:"grantId"`
	Known             bool   `json:"known"`
	Charged           uint64 `json:"charged,string"`
	UserLimited       bool   `json:"userLimited,omitempty"`
	GrantLimited      bool   `json:"grantLimited,omitempty"`
	UserLeft          uint64 `json:"userLeft,string"`
	GrantLeft         uint64 `json:"grantLeft,string"`
	OfflineLeft       uint64 `json:"offlineLeft,string"`
	Unconfirmed       uint64 `json:"unconfirmed,string"`
	Oldest            int64  `json:"oldest,omitempty"`
	Protected         string `json:"protected,omitempty"`
	Pending           uint64 `json:"pending,string"`
}

const UsagePageSize = 128
