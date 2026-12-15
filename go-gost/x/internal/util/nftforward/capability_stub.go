//go:build !linux

package nftforward

import (
	"context"
	"runtime"
	"time"
)

func probeSystemCapabilities(_ context.Context, instanceID string, _ bool) (CapabilityReport, error) {
	return CapabilityReport{
		InstanceID: instanceID,
		CheckedAt:  time.Now().UnixMilli(),
		State:      CapUnavailable,
		MarkMask:   "0x00ffff00",
		Reasons:    []string{"nftables kernel forwarding is only supported on Linux (current OS: " + runtime.GOOS + ")"},
	}, nil
}
