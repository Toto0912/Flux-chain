//go:build !linux

package nftforward

import (
	"context"
	"errors"
)

var errUnsupportedOS = errors.New("nftforward: Linux netlink nftables backend is unavailable on this OS")

// LinuxNetlinkBackend is a stub on non-Linux hosts so cross-compilation and non-Linux unit tests compile cleanly.
type LinuxNetlinkBackend struct{}

func NewLinuxNetlinkBackend() (*LinuxNetlinkBackend, error) {
	return &LinuxNetlinkBackend{}, nil
}

func (b *LinuxNetlinkBackend) ProbeCapabilities(ctx context.Context, instanceID string, activeVerify bool) (CapabilityReport, error) {
	return probeSystemCapabilities(ctx, instanceID, activeVerify)
}

func (b *LinuxNetlinkBackend) Apply(context.Context, string, []AppliedItem, []uint16, map[uint16]int) error {
	return errUnsupportedOS
}

func (b *LinuxNetlinkBackend) Inspect(context.Context, string) (InspectSnapshot, error) {
	return InspectSnapshot{}, errUnsupportedOS
}

func (b *LinuxNetlinkBackend) ReadCounters(context.Context, string, []uint16) (map[uint16]CounterReading, error) {
	return nil, errUnsupportedOS
}

func (b *LinuxNetlinkBackend) RenewLease(context.Context, string, map[uint16]int) error {
	return errUnsupportedOS
}

func (b *LinuxNetlinkBackend) FenceTokens(context.Context, string, []uint16, []uint16) error {
	return errUnsupportedOS
}

func (b *LinuxNetlinkBackend) ListConntrack(context.Context) ([]ConntrackFlow, error) {
	return nil, errUnsupportedOS
}

func (b *LinuxNetlinkBackend) DeleteConntrack(context.Context, map[uint16]PlanItem) error {
	return errUnsupportedOS
}

func (b *LinuxNetlinkBackend) Close() error {
	return nil
}
