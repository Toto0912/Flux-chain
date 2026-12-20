//go:build !linux

package nftforward

import (
	"context"
	"time"
)

const UDPHandoffTTL = 45 * time.Second

type UDPHandoff struct{}

func CaptureUDPHandoff(any) *UDPHandoff { return nil }

func (*UDPHandoff) Complete(context.Context, PlanItem) {}
