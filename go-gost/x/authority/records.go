package authority

import (
	"encoding/json"
	"strconv"

	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Keys reflect lifetime and ownership. In particular, a renewal never
// replaces another resource, the prepared config or a second user's balance.
const (
	permitKey byte = 'r'
	bundleKey byte = 'b'
	ownerKey  byte = 'o'
	walletKey byte = 'w'
	intentKey byte = 'i'
	resultKey byte = 's'
	keepKey   byte = 'k'
)

type permitRow struct {
	Record      *decision.Record    `json:",omitempty"`
	Restriction *wire.Restriction   `json:",omitempty"`
	Stop        *wire.Applied       `json:",omitempty"`
	Success     *decision.Successes `json:",omitempty"`
}
type ownerRow struct {
	Floor *decision.Floor `json:",omitempty"`
	Mode  *ModeState      `json:",omitempty"`
}
type walletRow struct {
	Wallet     *wire.Wallet `json:",omitempty"`
	Protection *Protection  `json:",omitempty"`
	Cap        *uint64      `json:",omitempty"`
}
type intentRow struct {
	Intent *string    `json:",omitempty"`
	Root   *wire.Root `json:",omitempty"`
}
type resultRow struct {
	Result  *wire.Applied `json:",omitempty"`
	Attempt *Attempt      `json:",omitempty"`
}

// Small scalars travel with the signed header. Keep belongs to one
// immutable manifest and is not rewritten on cursor or notice changes.
type scalars struct {
	Format                             int
	Site                               wire.Site
	Version, LastTime, ModeEpoch       int64
	Measured                           *MeterBounds           `json:",omitempty"`
	Policy                             *wire.ProtectionPolicy `json:",omitempty"`
	KernelRef                          string                 `json:",omitempty"`
	History                            History
	HaveIntents, HaveResults, HaveKeep bool
}

func metadata(s *Snapshot) scalars {
	h := s.History
	h.Current.Keep = nil
	return scalars{Format: s.Format, Site: s.Site, Version: s.Version, LastTime: s.LastTime, ModeEpoch: s.ModeEpoch,
		Measured: s.Measured, Policy: s.Policy, KernelRef: s.KernelRef, History: h,
		HaveKeep: s.History.Current.Keep != nil, HaveIntents: s.Steps.Intents != nil, HaveResults: s.Steps.Results != nil}
}

func (a scalars) snapshot() Snapshot {
	s := NewSnapshot(a.Site)
	s.Format, s.Version, s.LastTime, s.ModeEpoch = a.Format, a.Version, a.LastTime, a.ModeEpoch
	s.Measured, s.Policy, s.KernelRef, s.History = a.Measured, a.Policy, a.KernelRef, a.History
	if a.HaveKeep {
		s.History.Current.Keep = []wire.Retained{}
	}
	if a.HaveIntents {
		s.Steps.Intents = map[string]string{}
	}
	if a.HaveResults {
		s.Steps.Results = map[string]wire.Applied{}
	}
	return s
}

func lookup[K comparable, V any](m map[K]V, k K) *V {
	v, ok := m[k]
	if !ok {
		return nil
	}
	return &v
}
func loadInto[K comparable, V any](m *map[K]V, k K, v *V) {
	if v == nil {
		return
	}
	if *m == nil {
		*m = make(map[K]V)
	}
	(*m)[k] = *v
}

type batch struct {
	rows map[string][]byte
	err  error
}

func (b *batch) put(kind byte, k string, exists bool, v any) {
	if b.err != nil {
		return
	}
	if k == "" {
		b.err = wire.ErrReconcile
		return
	}
	var body []byte
	if exists {
		body, b.err = json.Marshal(v)
	}
	b.rows[string(kind)+k] = body
}

func encodeChanges(s *Snapshot, c changes, replaceKeep bool) (map[string][]byte, error) {
	b := batch{rows: map[string][]byte{}}
	for k := range c.resource {
		p := permitRow{lookup(s.Records, k), lookup(s.Restrictions, k), lookup(s.Stops, k), lookup(s.Successes, k)}
		b.put(permitKey, k, p != (permitRow{}), p)
		v := lookup(s.Bundles, k)
		b.put(bundleKey, k, v != nil, v)
	}
	for k := range c.owner {
		v := ownerRow{lookup(s.Floors, k), lookup(s.Modes, k)}
		b.put(ownerKey, k, v != (ownerRow{}), v)
	}
	for k := range c.wallet {
		uid, e := strconv.ParseInt(k, 10, 64)
		if e != nil || uid <= 0 || strconv.FormatInt(uid, 10) != k {
			return nil, wire.ErrInvalid
		}
		v := walletRow{lookup(s.Wallets, uid), lookup(s.Protected, uid), lookup(s.CapCeilings, uid)}
		b.put(walletKey, k, v != (walletRow{}), v)
	}
	for k := range c.intent {
		v := intentRow{lookup(s.Steps.Intents, k), lookup(s.Steps.Roots, k)}
		b.put(intentKey, k, v != (intentRow{}), v)
	}
	for k := range c.result {
		v := resultRow{lookup(s.Steps.Results, k), lookup(s.Pending, k)}
		b.put(resultKey, k, v != (resultRow{}), v)
	}
	if replaceKeep {
		v := s.History.Current.Keep
		b.put(keepKey, "current", len(v) > 0, v)
	}
	return b.rows, b.err
}

func decodeRecord(s *Snapshot, key string, body []byte) error {
	if len(key) < 2 {
		return wire.ErrReconcile
	}
	k := key[1:]
	switch key[0] {
	case permitKey:
		var v permitRow
		if wire.Strict(body, &v) != nil || v == (permitRow{}) {
			return wire.ErrReconcile
		}
		loadInto(&s.Records, k, v.Record)
		loadInto(&s.Restrictions, k, v.Restriction)
		loadInto(&s.Stops, k, v.Stop)
		loadInto(&s.Successes, k, v.Success)
	case bundleKey:
		var v Prepared
		if wire.Strict(body, &v) != nil {
			return wire.ErrReconcile
		}
		loadInto(&s.Bundles, k, &v)
	case ownerKey:
		var v ownerRow
		if wire.Strict(body, &v) != nil || v == (ownerRow{}) {
			return wire.ErrReconcile
		}
		loadInto(&s.Floors, k, v.Floor)
		loadInto(&s.Modes, k, v.Mode)
	case walletKey:
		uid, e := strconv.ParseInt(k, 10, 64)
		var v walletRow
		if e != nil || uid <= 0 || strconv.FormatInt(uid, 10) != k || wire.Strict(body, &v) != nil || v == (walletRow{}) {
			return wire.ErrReconcile
		}
		loadInto(&s.Wallets, uid, v.Wallet)
		loadInto(&s.Protected, uid, v.Protection)
		loadInto(&s.CapCeilings, uid, v.Cap)
	case intentKey:
		var v intentRow
		if wire.Strict(body, &v) != nil || v == (intentRow{}) {
			return wire.ErrReconcile
		}
		loadInto(&s.Steps.Intents, k, v.Intent)
		loadInto(&s.Steps.Roots, k, v.Root)
	case resultKey:
		var v resultRow
		if wire.Strict(body, &v) != nil || v == (resultRow{}) {
			return wire.ErrReconcile
		}
		loadInto(&s.Steps.Results, k, v.Result)
		loadInto(&s.Pending, k, v.Attempt)
	case keepKey:
		if k != "current" || wire.Strict(body, &s.History.Current.Keep) != nil || len(s.History.Current.Keep) == 0 {
			return wire.ErrReconcile
		}
	default:
		return wire.ErrReconcile
	}
	return nil
}

// Used only for a new database or the offline conversion of a verified set.
func allKeys(s *Snapshot) changes {
	c := changes{history: true}
	for k := range s.Records {
		touch(&c.resource, k)
	}
	for k := range s.Restrictions {
		touch(&c.resource, k)
	}
	for k := range s.Stops {
		touch(&c.resource, k)
	}
	for k := range s.Successes {
		touch(&c.resource, k)
	}
	for k := range s.Bundles {
		touch(&c.resource, k)
	}
	for k := range s.Floors {
		touch(&c.owner, k)
	}
	for k := range s.Modes {
		touch(&c.owner, k)
	}
	for k := range s.Wallets {
		touch(&c.wallet, strconv.FormatInt(k, 10))
	}
	for k := range s.Protected {
		touch(&c.wallet, strconv.FormatInt(k, 10))
	}
	for k := range s.CapCeilings {
		touch(&c.wallet, strconv.FormatInt(k, 10))
	}
	for k := range s.Steps.Intents {
		touch(&c.intent, k)
	}
	for k := range s.Steps.Roots {
		touch(&c.intent, k)
	}
	for k := range s.Steps.Results {
		touch(&c.result, k)
	}
	for k := range s.Pending {
		touch(&c.result, k)
	}
	return c
}
