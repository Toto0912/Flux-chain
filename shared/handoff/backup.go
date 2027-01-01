package handoff

import wire "github.com/Toto0912/Flux-chain/shared/protocol"

// Backup is a stopped node's non-secret index. Credentials, transfer plans,
// raw samples, and the actual documents remain on the original host.
type Backup struct {
	Progress                           wire.ReclaimReceipt
	Set                                string
	Site                               wire.Site
	Run, StoppedAt, Version, ModeEpoch int64
	Snapshot, Ledger, Kernel           string
	Resources                          map[string]PermitPosition
	Streams                            []StreamPosition
}

type PermitPosition struct {
	Scope                                 string
	Revision, Policy, Mode, Denied, Floor int64
	Stopped, Frozen                       bool
}

type StreamPosition struct {
	Stream     wire.StreamKey
	Identity   string
	Cursor     wire.Cursor
	Sent       *wire.Cursor `json:",omitempty"`
	Raw        wire.Position
	Pending    int
	Gap, Ended bool
}
