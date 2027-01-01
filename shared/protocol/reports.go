package protocol

import (
	"encoding/json"
	"github.com/Toto0912/Flux-chain/shared/protocol/gost"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

type Inventory struct {
	Authority *Evidence `json:"authority,omitempty"`
	gost.Config
	Resources []nft.InventoryEntry `json:"nftResources"`
	Complete  *bool                `json:"nftInventoryComplete"`
	Instance  string               `json:"nftInstanceId"`
}

type UsageReport struct {
	nft.UsageBatch
	AckVersion int `json:"ackVersion"`
}
type UsageACK struct {
	InstanceID string `json:"instanceId"`
	ResourceID string `json:"resourceId"`
	BindingID  string `json:"bindingId"`
	MeterEpoch int64  `json:"meterEpoch"`
	AckSeq     int64  `json:"ackSeq"`
	RawD       string `json:"rawD"`
	RawU       string `json:"rawU"`
	Digest     string `json:"digest"`
}

func ACK(b nft.UsageBatch) UsageACK {
	return UsageACK{b.InstanceID, b.ResourceID, b.BindingID, b.MeterEpoch, b.Seq, b.RawD, b.RawU, b.Digest}
}

type Event struct {
	Usage      *MeterOverview        `json:"usage,omitempty"`
	Capability *nft.CapabilityReport `json:"nftCapability,omitempty"`
	Domain     map[string]string     `json:"chainDomainVersions,omitempty"`
	FIFO       map[string]string     `json:"chainFifoTargets,omitempty"`
	Business   map[string]string     `json:"chainBusinessTargets,omitempty"`
	Info       *SystemInfo           `json:"-"`
}

func ParseEvent(b []byte) (Event, error) {
	var m map[string]json.RawMessage
	var ev Event
	if json.Unmarshal(b, &m) != nil || len(m) == 0 {
		return ev, ErrInvalid
	}
	if m["uptime"] != nil && m["bytes_received"] != nil && m["bytes_transmitted"] != nil && m["cpu_usage"] != nil && m["memory_usage"] != nil {
		var info SystemInfo
		if json.Unmarshal(b, &info) != nil {
			return ev, ErrInvalid
		}
		ev.Info = &info
		return ev, nil
	}
	if len(m) != 1 || json.Unmarshal(b, &ev) != nil || ev.Usage == nil && ev.Capability == nil && ev.Domain == nil && ev.FIFO == nil && ev.Business == nil {
		return Event{}, ErrInvalid
	}
	return ev, nil
}
