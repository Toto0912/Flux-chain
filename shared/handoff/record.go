package handoff

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const (
	Ready    = "ready"
	Freeze   = "freeze"
	Activate = "activate"
	Commit   = "commit"
	Complete = "complete"
	Cancel   = "cancel"
)

var ErrMismatch = errors.New("交接材料与当前主机、实例、批次、发行构建或上一步不匹配")

// A role is a participant. A single machine may run both the panel and a node.
// These are public digests and identifiers. Backups, secrets, tokens and raw
// probe configuration never cross hosts.
type Site struct {
	Batch      string `json:"batch"`
	Deployment string `json:"deployment"`
	Release    string `json:"release"`
}

func (s Site) Valid() bool {
	return wire.ValidBatch(s.Batch) && s.Batch != "new" && s.Batch != "activation" && Digest(s.Deployment) && Digest(s.Release)
}
func Participant(node int64) string {
	if node == 0 {
		return "panel"
	}
	return fmt.Sprintf("node/%d", node)
}

type Round struct {
	Number int    `json:"number"`
	Scope  string `json:"scope"`
	Since  int64  `json:"since"`
}

type Request struct {
	Round int `json:"round,omitempty"`
	Site
	Node  int64  `json:"node"`
	Step  string `json:"step"`
	Input string `json:"input"`
	Scope string `json:"scope"`
	ID    string `json:"id"`
	Sent  int64  `json:"sent"`
	Seal  string `json:"seal"`
}
type Result struct {
	Request      Request `json:"request"`
	RecordID     string  `json:"recordId"`
	Host         string  `json:"host"`
	Architecture string  `json:"architecture"`
	Instance     string  `json:"instance"`
	Source       string  `json:"source"`
	Target       string  `json:"target"`
	Evidence     string  `json:"evidence"`
	At           int64   `json:"at"`
	Seal         string  `json:"seal"`
}

func sign(key, kind string, v any) string {
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte("flux-chain/handoff/1.9.9-to-2.0.0/" + kind + "\x00"))
	if json.NewEncoder(mac).Encode(v) != nil {
		return ""
	}
	return hex.EncodeToString(mac.Sum(nil))
}
func (r Request) seal(key string) string { r.Seal = ""; return sign(key, "instruction", r) }
func (r Result) seal(key string) string  { r.Seal = ""; return sign(key, "receipt", r) }
func (s Site) Issue(key string, node int64, step, input, scope string) (Request, error) {
	return s.IssueRound(key, node, step, input, scope, 0)
}
func (s Site) IssueRound(key string, node int64, step, input, scope string, round int) (Request, error) {
	r := Request{Round: round, Site: s, Node: node, Step: step, Input: input, Scope: scope, ID: wire.ID(), Sent: time.Now().UnixMilli()}
	r.Seal = r.seal(key)
	return r, r.Check(key)
}
func (r Request) Check(key string) error {
	if r.Round < 0 || r.Round > 0 && r.Step != Commit || !r.Site.Valid() || key == "" || r.Node < 0 || !wire.ValidBatch(r.ID) || r.Sent <= 0 || !Digest(r.Input) || !Digest(r.Scope) || !hmac.Equal([]byte(r.seal(key)), []byte(r.Seal)) {
		return ErrMismatch
	}
	switch r.Step {
	case Ready, Freeze, Activate, Commit, Complete, Cancel:
		return nil
	}
	return ErrMismatch
}
func (r Request) Answer(key, host, arch, instance, evidence string, v Release) (Result, error) {
	x := Result{Request: r, RecordID: wire.ID(), Host: host, Architecture: arch, Instance: instance, Source: OldNode(arch), Target: v.Files["gost-linux-"+arch], Evidence: evidence, At: time.Now().UnixMilli()}
	if r.Node == 0 {
		x.Source = OldPair()
		x.Target = v.ImagePair()
	}
	x.Seal = x.seal(key)
	return x, x.Check(key, v, r)
}
func (x Result) Check(key string, v Release, want Request) error {
	if x.Request != want || want.Check(key) != nil || v.Check() != nil || want.Release != Hash(v) || !Digest(x.Host) || !Digest(x.Evidence) || !wire.ValidBatch(x.RecordID) || x.At <= 0 || !hmac.Equal([]byte(x.seal(key)), []byte(x.Seal)) {
		return ErrMismatch
	}
	if (want.Step == Commit || want.Step == Complete) && x.Instance == "" {
		return ErrMismatch
	}
	if want.Node == 0 {
		if x.Architecture != "amd64" || x.Source != OldPair() || x.Target != v.ImagePair() {
			return ErrMismatch
		}
	} else if OldNode(x.Architecture) == "" || x.Source != OldNode(x.Architecture) || x.Target != v.Files["gost-linux-"+x.Architecture] {
		return ErrMismatch
	}
	return nil
}

// Validation is per participant and per requested phase. Duplicates of
// the original response do not mint new evidence. Replacing an accepted
// response is a conflict even if the second one is otherwise well formed.
func (x Result) Follows(prev Result) bool {
	a, b := x.Request, prev.Request
	if a.Input != Hash(prev) || a.Site != b.Site || a.Node != b.Node || a.ID == b.ID || x.RecordID == prev.RecordID || x.Host != prev.Host || x.Architecture != prev.Architecture || x.Target != prev.Target || prev.Instance != "" && x.Instance != prev.Instance {
		return false
	}
	switch a.Step {
	case Freeze:
		return b.Step == Ready
	case Activate:
		return b.Step == Freeze
	case Commit:
		return b.Step == Activate
	case Complete:
		return b.Step == Commit
	case Cancel:
		return b.Step == Ready || b.Step == Freeze
	}
	return false
}
