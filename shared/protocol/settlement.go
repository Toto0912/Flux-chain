package protocol

import (
	"math"
	"math/big"
	"regexp"
)

// Both directions retain the original counters. Decimal strings avoid losing
// low bits when snapshots pass through a JSON consumer using binary64.
type Position struct {
	D uint64 `json:"d,string"`
	U uint64 `json:"u,string"`
}

func (p Position) Covers(q Position) bool { return p.D >= q.D && p.U >= q.U }
func (p Position) Delta(q Position) (Position, error) {
	if !p.Covers(q) {
		return Position{}, ErrInvalid
	}
	return Position{p.D - q.D, p.U - q.U}, nil
}
func (p Position) Plus(q Position) (Position, error) {
	sum := Position{p.D + q.D, p.U + q.U}
	if !sum.Covers(p) {
		return Position{}, ErrInvalid
	}
	return sum, nil
}
func (p Position) Total() uint64 {
	if p.D > math.MaxUint64-p.U {
		return math.MaxUint64
	}
	return p.D + p.U
}

type StreamKey struct {
	Site       Site   `json:"site"`
	StreamID   string `json:"streamId"`
	MeterEpoch int64  `json:"meterEpoch"`
}

func (k StreamKey) Valid() bool { return k.Site.Valid() && k.StreamID != "" && k.MeterEpoch > 0 }
func (k StreamKey) Key() string { return Fingerprint("stream", k) }

// Meter is immutable for the lifetime of a physical stream. Periods, policy
// revisions and tariffs are deliberately not part of its identity.
type Meter struct {
	Stream      StreamKey `json:"stream"`
	Owner       Owner     `json:"owner"`
	Generation  int64     `json:"generation"`
	Engine      string    `json:"engine"`
	BindingID   string    `json:"bindingId"`
	ResourceID  string    `json:"resourceId"`
	ServiceName string    `json:"serviceName"`
	UserID      int64     `json:"userId"`
	GrantID     int64     `json:"grantId,omitempty"`
	TunnelID    int64     `json:"tunnelId,omitempty"`
	MeterBasis  string    `json:"meterBasis"`
	OriginRef   string    `json:"originRef"`
	Origin      Position  `json:"origin"`
	StatsOnly   bool      `json:"statsOnly"`
}

func (m Meter) Valid() bool {
	if !m.Stream.Valid() || !m.Owner.Valid() || m.Generation <= 0 || m.BindingID == "" || m.ResourceID == "" || m.OriginRef == "" || m.ServiceName == "" || m.UserID <= 0 || m.GrantID < 0 {
		return false
	}
	if m.StatsOnly != (m.Owner.OwnerKind == "chain") || !m.StatsOnly && m.TunnelID <= 0 || m.StatsOnly && m.GrantID != 0 {
		return false
	}
	return m.Engine == "gost" && m.MeterBasis == "gost_payload" || m.Engine == "nftables" && m.MeterBasis == "nft_ip_bytes"
}

type Price struct {
	PricingRev int64    `json:"pricingRev"`
	Ratio      string   `json:"ratio"`
	FlowMode   int64    `json:"flowMode"`
	Base       Position `json:"base"`
}

var decimalRatio = regexp.MustCompile(`^(?:0|[1-9][0-9]{0,2})(?:\.[0-9]{1,6})?$`)

func (p Price) Valid() bool {
	if p.PricingRev <= 0 || p.FlowMode < 1 || p.FlowMode > 2 || !decimalRatio.MatchString(p.Ratio) {
		return false
	}
	v, ok := new(big.Rat).SetString(p.Ratio)
	return ok && v.Sign() > 0 && v.Cmp(big.NewRat(100, 1)) <= 0
}

// Charge uses the same floor-per-direction rule at the sender and receiver.
// For GOST the caller supplies one original interval with old=0. For nft
// both inputs are relative to the immutable tariff origin.
func Charge(raw, old uint64, ratio string, mode int64) (int64, error) {
	if old > raw || mode != 1 && mode != 2 {
		return 0, ErrInvalid
	}
	if ratio == "" {
		ratio = "1"
	}
	factor, ok := new(big.Rat).SetString(ratio)
	if !ok || factor.Sign() < 0 {
		return 0, ErrInvalid
	}
	at := func(n uint64) *big.Int {
		v := new(big.Int).SetUint64(n)
		v.Mul(v, factor.Num())
		return v.Quo(v, factor.Denom())
	}
	value := at(raw)
	value.Sub(value, at(old))
	value.Mul(value, big.NewInt(mode))
	if !value.IsInt64() {
		return 0, ErrInvalid
	}
	return value.Int64(), nil
}

func (p Price) Cost(engine string, start, end Position) (Position, error) {
	if !p.Valid() || !end.Covers(start) || !start.Covers(p.Base) {
		return Position{}, ErrInvalid
	}
	base := p.Base
	if engine == "gost" {
		base = start
	} else if engine != "nftables" {
		return Position{}, ErrInvalid
	}
	d, e := Charge(end.D-base.D, start.D-base.D, p.Ratio, p.FlowMode)
	if e != nil {
		return Position{}, e
	}
	u, e := Charge(end.U-base.U, start.U-base.U, p.Ratio, p.FlowMode)
	if e != nil {
		return Position{}, e
	}
	return Position{uint64(d), uint64(u)}, nil
}

type MeterSample struct {
	Order         int64    `json:"order"`
	StartAt       int64    `json:"startAt"`
	EndAt         int64    `json:"endAt"`
	UncertaintyMS int64    `json:"uncertaintyMs"`
	Raw           Position `json:"raw"`
}
type StopEvidence struct {
	StepID    string   `json:"stepId"`
	StoppedAt int64    `json:"stoppedAt"`
	Proof     string   `json:"proof"`
	Final     Position `json:"final"`
}
type Settlement struct {
	Meter       Meter         `json:"meter"`
	PolicyEpoch int64         `json:"policyEpoch"`
	Price       Price         `json:"price"`
	UserPeriod  Period        `json:"userPeriod"`
	GrantPeriod *Period       `json:"grantPeriod,omitempty"`
	Seq         int64         `json:"seq"`
	RawStart    Position      `json:"rawStart"`
	RawEnd      Position      `json:"rawEnd"`
	Samples     []MeterSample `json:"samples"`
	DueAt       int64         `json:"dueAt"`
	StreamFinal bool          `json:"streamFinal"`
	Stop        *StopEvidence `json:"stop,omitempty"`
	Digest      string        `json:"digest"`
}

func (s Settlement) Sum() string     { s.Digest = ""; return Fingerprint("settle-v1", s) }
func (s Settlement) Deadline() int64 { return s.DueAt + 5000 }
func (s Settlement) Validate() error {
	m := s.Meter
	if !m.Valid() || s.PolicyEpoch <= 0 || s.Seq <= 0 || !s.Price.Valid() || !s.Price.Base.Covers(m.Origin) || !s.RawStart.Covers(s.Price.Base) || s.DueAt <= 0 || s.DueAt > math.MaxInt64-5000 || !s.UserPeriod.Valid() || s.UserPeriod.SubjectID != m.UserID || s.Digest == "" || s.Sum() != s.Digest {
		return ErrInvalid
	}
	if (s.GrantPeriod != nil) != (m.GrantID > 0) || s.GrantPeriod != nil && (!s.GrantPeriod.Valid() || s.GrantPeriod.SubjectID != m.GrantID) {
		return ErrInvalid
	}
	pos := s.RawStart
	var order, end int64
	for _, p := range s.Samples {
		if p.Order <= 0 || order > 0 && p.Order != order+1 || p.StartAt <= 0 || p.StartAt < end || p.EndAt < p.StartAt || p.UncertaintyMS < 0 || p.UncertaintyMS > p.StartAt || p.EndAt > math.MaxInt64-p.UncertaintyMS {
			return ErrInvalid
		}
		var err error
		if m.Engine == "gost" {
			pos, err = pos.Plus(p.Raw)
		} else if p.Raw.Covers(pos) {
			pos = p.Raw
		} else {
			return ErrInvalid
		}
		if err != nil {
			return err
		}
		order, end = p.Order, p.EndAt
	}
	if s.RawEnd != pos || s.StreamFinal != (s.Stop != nil) {
		return ErrInvalid
	}
	if !s.StreamFinal && s.RawEnd == s.RawStart {
		return ErrInvalid
	}
	if s.StreamFinal && (s.Stop.StoppedAt <= 0 || s.Stop.StoppedAt < end || s.Stop.StepID == "" || s.Stop.Proof == "" || s.Stop.Final != pos) {
		return ErrInvalid
	}
	return nil
}

func (s Settlement) Cost() (Position, error) {
	if s.Meter.Engine == "nftables" {
		return s.Price.Cost(s.Meter.Engine, s.RawStart, s.RawEnd)
	}
	total, previous := Position{}, s.RawStart
	for _, sample := range s.Samples {
		next, e := previous.Plus(sample.Raw)
		if e != nil {
			return Position{}, e
		}
		amount, e := s.Price.Cost("gost", previous, next)
		if e != nil {
			return Position{}, e
		}
		if total, e = total.Plus(amount); e != nil {
			return Position{}, e
		}
		previous = next
	}
	return total, nil
}

type SettlementACK struct {
	Stream      StreamKey `json:"stream"`
	Seq         int64     `json:"seq"`
	Digest      string    `json:"digest"`
	RawStart    Position  `json:"rawStart"`
	RawEnd      Position  `json:"rawEnd"`
	Charged     Position  `json:"charged"`
	StreamFinal bool      `json:"streamFinal"`
}

func (s Settlement) ACK(charged Position) SettlementACK {
	return SettlementACK{Stream: s.Meter.Stream, Seq: s.Seq, Digest: s.Digest, RawStart: s.RawStart, RawEnd: s.RawEnd, Charged: charged, StreamFinal: s.StreamFinal}
}
func (a SettlementACK) Matches(s Settlement) bool {
	return s.Validate() == nil && a == s.ACK(a.Charged)
}

type SettlementResult struct {
	ACK    *SettlementACK `json:"ack,omitempty"`
	Reason string         `json:"reason,omitempty"`
	Cursor *Cursor        `json:"cursor,omitempty"`
}
