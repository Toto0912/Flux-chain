package protocol

import (
	"encoding/hex"
	"strings"
)

// Root is comparable. Its ordering is local to the installation. It is not
// an authority revision, a billing sequence or a data-plane ordering fence.
type Root struct {
	OpSeq      int64  `json:"opSeq,omitempty"`
	RootDigest string `json:"rootDigest,omitempty"`
}

func IsDigest(s string) bool {
	if len(s) != 64 || s != strings.ToLower(s) {
		return false
	}
	_, e := hex.DecodeString(s)
	return e == nil
}
func (r Root) Valid() bool { return r.OpSeq > 0 && IsDigest(r.RootDigest) }
func (s Site) Key() string { return Fingerprint("authority-site", s) }
func (s Scope) Slot() string {
	// Tokens become known *after* a kernel preparation. The slot fixes
	// everything else about the physical object before contacting a node.
	s.Object.Token = ""
	return Fingerprint("authority-slot", []any{s.Owner, s.Object})
}
func (s Step) Bound() bool {
	if s.Action == "inspect" {
		return s.Root == (Root{})
	}
	return s.Root.Valid()
}

const HistoryCapability = "authorityHistoryV1"

func (x SyncAuthority) Bound() bool {
	if c := x.Operation; c != nil && (!c.Step.Bound() || c.Scope.Object.Site != x.Site || !c.Valid()) {
		return false
	}
	for _, a := range x.Items {
		if !a.Step.Root.Valid() || a.Step.Action != a.Permit.Mode || a.Scope.Object.Site != x.Site || a.Step.IntentDigest != IntentID(a.Step.OpID, a.Scope) || !a.Step.Matches(a.Scope, a.Payload()) {
			return false
		}
	}
	return true
}
func (x RestrictAuthority) Bound() bool {
	for _, r := range x.Items {
		if !r.Step.Root.Valid() || r.Step.Action != "restrict" || r.Scope.Object.Site != x.Site || r.Step.IntentDigest != IntentID(r.Step.OpID, r.Scope) || !r.Valid() {
			return false
		}
	}
	return true
}
