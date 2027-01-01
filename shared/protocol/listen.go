package protocol

import "strings"

// A bind rejection never identifies the process holding the socket.
// Keep platform error text and local addresses on the node.
const (
	AddressInUse       = "EADDRINUSE"
	AddressUnavailable = "EADDRNOTAVAIL"
	ListenDenied       = "EACCES"
)

type ListenFailure struct {
	Code    string `json:"code"`
	Network string `json:"network"`
}

func (f *ListenFailure) Error() string { return ErrListen.Error() }
func (f *ListenFailure) Unwrap() error { return ErrListen }

func (f *ListenFailure) Valid() bool {
	return f != nil && (f.Code == AddressInUse || f.Code == AddressUnavailable || f.Code == ListenDenied) &&
		(f.Network == "tcp" || f.Network == "udp")
}

func ListenNetwork(listener string) string {
	switch strings.ToLower(listener) {
	case "udp", "quic", "kcp":
		return "udp"
	}
	return "tcp"
}

// A legacy refusal remains valid for cleanup, never for automatic failover.
func (r Applied) ListenProof() string {
	if r.Listen == nil {
		return Fingerprint("prepare-rejected", r.Step)
	}
	return Fingerprint("prepare-listen-rejected", []any{r.Step, r.Listen})
}

func (r Applied) RejectedListen(scope Scope, step Step) bool {
	return step.Action == "prepare" && r.Closed == nil && r.Scope == scope && r.Step == step &&
		r.Result == "REJECTED" && r.Reason == "listen" && (r.Listen == nil || r.Listen.Valid()) &&
		r.Proof == r.ListenProof()
}
