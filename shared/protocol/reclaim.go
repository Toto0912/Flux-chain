package protocol

import (
	"cmp"
	"encoding/json"
	"errors"
	"slices"
)

const (
	ReclaimKind     = "ReclaimAuthority"
	Committed       = "COMMITTED"
	NeedsRecheck    = "NEEDS_RECHECK"
	OperationClosed = "OPERATION_CLOSED"
	HistoryLimit    = 8 << 20
	HistoryPage     = 512 << 10
)

var ErrClosed = errors.New("操作已结束，不能重新执行")

// Authorization revisions, wallet versions and connection IDs are not
// identities. Every exception fixes a generation, plan and exact action.
type Retained struct {
	Root
	Member     string `json:"member"`
	Generation int64  `json:"generation"`
	OpID       string `json:"opId"`
	Intent     string `json:"intentDigest"`
	Action     string `json:"action"`
	Purpose    string `json:"purpose"`
	CommandID  string `json:"commandId,omitempty"`
	Digest     string `json:"digest,omitempty"`
	Until      int64  `json:"until,omitempty"`
}

func MemberKey(s Scope) string {
	s.PolicyEpoch = 0 // separately checked against the durable policy floor
	return Fingerprint("authority-member", s)
}
func Retain(s Scope, st Step, purpose string, until int64) Retained {
	k := Retained{Root: st.Root, Member: MemberKey(s), Generation: s.Object.Generation, OpID: st.OpID, Intent: st.IntentDigest, Action: st.Action, Purpose: purpose, Until: until}
	if purpose == "receipt" || purpose == "retry" {
		k.CommandID = st.CommandID
		k.Digest = st.Digest
	}
	return k
}
func (v Retained) Valid() bool {
	if !v.Root.Valid() || !IsDigest(v.Member) || v.Generation <= 0 || v.OpID == "" || len(v.OpID) > 96 || !IsDigest(v.Intent) || v.Action == "" || len(v.Action) > 48 || v.Action == "inspect" || v.Until < 0 {
		return false
	}
	switch v.Purpose {
	case "receipt", "retry":
		return IsDigest(v.CommandID) && IsDigest(v.Digest)
	case "renew":
		if v.Action != Online && v.Action != Autonomous {
			return false
		}
	case "finish": // declared child, subject to the original business checks
	default:
		return false
	}
	return v.CommandID == "" && v.Digest == ""
}
func compareKeep(a, b Retained) int {
	return cmp.Or(cmp.Compare(a.OpSeq, b.OpSeq), cmp.Compare(a.Member, b.Member), cmp.Compare(a.OpID, b.OpID), cmp.Compare(a.Action, b.Action), cmp.Compare(a.Purpose, b.Purpose), cmp.Compare(a.CommandID, b.CommandID))
}
func (v Retained) covers(k Retained) bool {
	// Reading an exact, already obtained proof has no execution window.
	// Moving from execution to receipt-only must remain possible after
	// the original deadline, but it cannot be reversed.
	if k.Purpose != "receipt" && v.Until != 0 && (k.Until == 0 || v.Until < k.Until) {
		return false
	}
	if v.Purpose == "finish" || v.Purpose == "renew" {
		if v.Purpose == "renew" && k.Purpose == "finish" {
			return false
		}
		k.CommandID = ""
		k.Digest = ""
	} else if k.Purpose != "receipt" && v.Purpose != k.Purpose {
		return false
	}
	k.Until = v.Until
	k.Purpose = v.Purpose
	return v == k
}

type Boundary struct {
	Version  int    `json:"version"`
	Site     Site   `json:"site"`
	BatchID  string `json:"batchId"`
	BatchNo  int64  `json:"batchNo"`
	Previous string `json:"previousDigest"`
	Through  int64  `json:"closedThrough"`
	Digest   string `json:"manifestDigest"`
	Count    int    `json:"count"`
	Parts    int    `json:"parts"`
}

func (b Boundary) Valid() bool {
	return b.Version == 1 && b.Site.Valid() && len(b.BatchID) == 32 && b.BatchNo > 0 && (b.Previous == "" || IsDigest(b.Previous)) && b.Through > 0 && IsDigest(b.Digest) && b.Count >= 0 && b.Count <= HistoryLimit/256 && b.Parts > 0 && b.Parts <= 128
}

type Manifest struct {
	Boundary
	Keep []Retained `json:"keep"`
}

func (m Manifest) digest() string {
	m.Digest = ""
	if len(m.Keep) == 0 {
		m.Keep = nil
	}
	return Fingerprint("control-close-v1", m)
}
func (m Manifest) Valid() bool {
	if !m.Boundary.Valid() || m.Count != len(m.Keep) || m.digest() != m.Digest {
		return false
	}
	for i, k := range m.Keep {
		if !k.Valid() || k.OpSeq > m.Through || i > 0 && compareKeep(m.Keep[i-1], k) >= 0 {
			return false
		}
	}
	return true
}
func (m Manifest) group(k Retained) []Retained {
	i, _ := slices.BinarySearchFunc(m.Keep, k, func(a, b Retained) int {
		return cmp.Or(cmp.Compare(a.OpSeq, b.OpSeq), cmp.Compare(a.Member, b.Member), cmp.Compare(a.OpID, b.OpID), cmp.Compare(a.Action, b.Action))
	})
	j := i
	for j < len(m.Keep) {
		a := m.Keep[j]
		if a.OpSeq != k.OpSeq || a.Member != k.Member || a.OpID != k.OpID || a.Action != k.Action {
			break
		}
		j++
	}
	return m.Keep[i:j]
}
func (m Manifest) Extends(old Manifest) bool {
	if !m.Valid() || m.BatchNo <= old.BatchNo || m.Previous != old.Digest || m.Through < old.Through || old.Through > 0 && (m.Site != old.Site || m.BatchID == old.BatchID) {
		return false
	}
	return old.Covers(m.Keep)
}

type Disposition int

const (
	Executable Disposition = iota
	ReceiptOnly
	Closed
)

// Authorization to continue checking, never proof that an action succeeded.
func (m Manifest) Check(s Scope, st Step, now int64) Disposition {
	if st.Action == "inspect" || st.OpSeq > m.Through {
		return Executable
	}
	x := Retain(s, st, "retry", 0)
	r := Closed
	for _, a := range m.group(x) {
		k := x
		k.Until = a.Until
		k.Purpose = "receipt"
		if !a.covers(k) {
			continue
		}
		if a.Purpose != "receipt" && (a.Until == 0 || now <= 0 || now < a.Until) {
			return Executable
		}
		r = ReceiptOnly
	}
	return r
}

type Checkpoint struct {
	Boundary
	Commit int64 `json:"commit"`
}

func (c Checkpoint) Valid() bool { return c.Boundary.Valid() && c.Commit > 0 }

// Owner checks are limited to one sweep page. They never change the
// manifest: acknowledgement of a close does not imply local deletion.
const MaxOwnerChecks = 32

type ReclaimAuthority struct {
	CheckOwners []Owner     `json:"checkOwners,omitempty"`
	Site        Site        `json:"site"`
	Action      string      `json:"action"`
	Header      *Boundary   `json:"header,omitempty"`
	Part        int         `json:"part,omitempty"`
	Keep        []Retained  `json:"keep,omitempty"`
	PageDigest  string      `json:"pageDigest,omitempty"`
	Confirm     *Checkpoint `json:"confirm,omitempty"`
}
type ReclaimReceipt struct {
	ReleasedOwners []Owner     `json:"releasedOwners,omitempty"`
	Site           Site        `json:"site"`
	Result         string      `json:"result"`
	Applied        *Checkpoint `json:"applied,omitempty"`
	Confirmed      bool        `json:"confirmed,omitempty"`
	Rejected       *Boundary   `json:"rejected,omitempty"`
	Difference     string      `json:"difference,omitempty"`
	Highest        int64       `json:"highest,omitempty"`
	Part           int         `json:"part,omitempty"`
	PageDigest     string      `json:"pageDigest,omitempty"`
}

func (q ReclaimAuthority) digest() string {
	q.PageDigest = ""
	return Fingerprint("control-close-page", q)
}
func (q ReclaimAuthority) Valid() bool {
	if !q.Site.Valid() {
		return false
	}
	if len(q.CheckOwners) > 0 {
		if q.Action != "query" || len(q.CheckOwners) > MaxOwnerChecks {
			return false
		}
		for i, owner := range q.CheckOwners {
			if !owner.Valid() || slices.Contains(q.CheckOwners[:i], owner) {
				return false
			}
		}
	}
	if q.Action == "part" {
		b := q.Header
		return b != nil && q.Site == b.Site && b.Valid() && q.Confirm == nil && q.Part >= 1 && q.Part <= b.Parts && len(q.Keep) <= b.Count && (len(q.Keep) > 0 || b.Count == 0 && b.Parts == 1) && q.digest() == q.PageDigest
	}
	if q.Header != nil || q.Part != 0 || len(q.Keep) > 0 || q.PageDigest != "" {
		return false
	}
	return (q.Action == "query" && q.Confirm == nil) || (q.Action == "confirm" && q.Confirm != nil && q.Confirm.Valid() && q.Site == q.Confirm.Site)
}
func cuts(list []Retained) ([]int, error) {
	total, n := 0, 0
	var ends []int
	for i, v := range list {
		data, e := json.Marshal(v)
		if e != nil || len(data) > HistoryPage-4096 {
			return nil, ErrInvalid
		}
		size := len(data) + 1
		if n+size > HistoryPage-4096 {
			ends = append(ends, i)
			n = 0
		}
		n += size
		total += size
		if total > HistoryLimit-4096 {
			return nil, ErrRestricted
		}
	}
	return append(ends, len(list)), nil
}
func NewManifest(site Site, no, through int64, previous string, keep []Retained) (Manifest, error) {
	keep = slices.Clone(keep)
	slices.SortFunc(keep, compareKeep)
	keep = slices.Compact(keep)
	if keep == nil {
		keep = []Retained{}
	}
	ends, e := cuts(keep)
	if e != nil {
		return Manifest{}, e
	}
	m := Manifest{Boundary: Boundary{Version: 1, Site: site, BatchID: ID(), BatchNo: no, Previous: previous, Through: through, Count: len(keep), Parts: len(ends)}, Keep: keep}
	m.Digest = m.digest()
	if !m.Valid() {
		return Manifest{}, ErrInvalid
	}
	return m, nil
}
func (m Manifest) Split() ([]ReclaimAuthority, error) {
	ends, e := cuts(m.Keep)
	if e != nil || len(ends) != m.Parts || !m.Valid() {
		return nil, ErrInvalid
	}
	var pages []ReclaimAuthority
	i := 0
	for j, k := range ends {
		q := ReclaimAuthority{Action: "part", Site: m.Site, Header: &m.Boundary, Part: j + 1, Keep: m.Keep[i:k]}
		q.PageDigest = q.digest()
		pages = append(pages, q)
		i = k
	}
	return pages, nil
}

// Assembly is connection-local. Only a complete, canonical list can leave it.
type Assembly struct {
	sid         string
	m           Manifest
	bytes, next int
}

func (a *Assembly) Add(sid string, q ReclaimAuthority) (*Manifest, error) {
	bad := func() (*Manifest, error) { *a = Assembly{}; return nil, ErrInvalid }
	if q.Action != "part" || sid == "" || !q.Valid() {
		return bad()
	}
	if q.Part == 1 {
		*a = Assembly{sid: sid, m: Manifest{Boundary: *q.Header}, next: 1}
	}
	data, e := json.Marshal(q)
	if e != nil || len(data) > HistoryPage || a.sid != sid || a.next != q.Part || a.m.Boundary != *q.Header || len(a.m.Keep)+len(q.Keep) > q.Header.Count {
		return bad()
	}
	a.bytes += len(data)
	if a.bytes > HistoryLimit+4096*q.Header.Parts {
		return bad()
	}
	a.m.Keep = append(a.m.Keep, q.Keep...)
	a.next++
	if q.Part != q.Header.Parts {
		return nil, nil
	}
	m := a.m
	*a = Assembly{}
	if !m.Valid() {
		return nil, ErrInvalid
	}
	return &m, nil
}

func (x Applied) ClosedFor(s Scope, st Step) bool {
	return x.Result == OperationClosed && x.Scope == s && x.Step == st && st.Root.Valid() && x.Closed != nil && x.Closed.Valid() && x.Closed.Site == s.Object.Site && st.OpSeq <= x.Closed.Through && x.Proof == "" && x.AppliedUntil == 0 && x.AppliedRev == 0 && x.Price == nil && x.Details == nil && x.BaseAt == 0
}

// Covers compares an updated dependency projection to the frozen set.
// Independent, newer roots have not been proposed for closure.
func (m Manifest) Covers(list []Retained) bool {
	for _, k := range list {
		if k.OpSeq > m.Through {
			continue
		}
		if !slices.ContainsFunc(m.group(k), func(a Retained) bool { return a.covers(k) }) {
			return false
		}
	}
	return true
}

// AllowsUntil binds the effect, not just the command's arrival time.
// Only a matching executable exception can admit a finite grant.
func (m Manifest) AllowsUntil(s Scope, st Step, end int64) bool {
	if st.OpSeq > m.Through {
		return true
	}
	k := Retain(s, st, "retry", end)
	for _, v := range m.group(k) {
		if v.Purpose != "receipt" && v.covers(k) {
			return true
		}
	}
	return false
}
