package stunprobe

import (
	"context"
	"github.com/go-gost/x/internal/util/segment"
	"net"
	"strings"

	"github.com/go-gost/core/handler"
	md "github.com/go-gost/core/metadata"
	"github.com/go-gost/x/internal/util/stunprobe"
	mdutil "github.com/go-gost/x/metadata/util"
	"github.com/go-gost/x/registry"
)

func init() {
	registry.HandlerRegistry().Register("fluxchain-stun", newHandler)
}

type probeHandler struct {
	service     string
	nextHop     string
	echoTarget  string
	echoTargets []string
	key         []byte
	echoKey     []byte
}

func newHandler(opts ...handler.Option) handler.Handler {
	var o handler.Options
	for _, opt := range opts {
		opt(&o)
	}
	return &probeHandler{service: o.Service}
}

func (h *probeHandler) Init(metadata md.Metadata) error {
	h.nextHop = mdutil.GetString(metadata, "nextHop")
	h.echoTarget = strings.TrimSpace(mdutil.GetString(metadata, "echoTarget"))
	h.echoTargets = nil
	for _, target := range mdutil.GetStrings(metadata, "echoTargets") {
		if trimmed := strings.TrimSpace(target); trimmed != "" {
			h.echoTargets = append(h.echoTargets, trimmed)
		}
	}
	key, err := stunprobe.ParseKey(mdutil.GetString(metadata, "fluxchainStunKey"))
	if err != nil {
		return err
	}
	h.key = key
	if h.echoTarget != "" || len(h.echoTargets) > 0 {
		rawEchoKey := strings.TrimSpace(mdutil.GetString(metadata, "udpEchoKey"))
		if rawEchoKey != "" {
			echoKey, err := stunprobe.ParseEchoKey(rawEchoKey)
			if err != nil {
				return err
			}
			h.echoKey = echoKey
		}
	}
	return nil
}

func (h *probeHandler) Handle(ctx context.Context, conn net.Conn, _ ...handler.HandleOption) error {
	defer conn.Close()
	ctx, cancel := context.WithTimeout(ctx, stunprobe.MaxTimeout)
	defer cancel()
	// Accepted UDP peers share a socket. Closing this peer unblocks its read
	// without putting a deadline on the listener that serves later probes.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	var packet [128]byte
	n, err := conn.Read(packet[:])
	if err != nil {
		return err
	}
	if n >= 4 && string(packet[:4]) == segment.Magic {
		if ack := segment.Answer(h.service, packet[:n]); ack != nil {
			_, err = conn.Write(ack)
		}
		return err
	}
	reply, err := stunprobe.RelayTargets(ctx, h.nextHop, h.echoTargets, h.echoTarget, packet[:n], h.key, h.echoKey)
	if err != nil || reply == nil {
		return err
	}
	_, err = conn.Write(reply)
	return err
}
