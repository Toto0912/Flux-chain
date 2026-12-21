package stunprobe

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strconv"
	"strings"

	"github.com/go-gost/core/handler"
	md "github.com/go-gost/core/metadata"
	"github.com/go-gost/x/internal/util/nftforward"
	"github.com/go-gost/x/internal/util/segment"
	"github.com/go-gost/x/internal/util/stunprobe"
	mdutil "github.com/go-gost/x/metadata/util"
	"github.com/go-gost/x/registry"
)

func init() {
	registry.HandlerRegistry().Register("fluxchain-stun", newHandler)
}

type probeHandler struct {
	domains     []nftforward.ProbeTarget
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
	h.domains = nil
	if raw := mdutil.GetString(metadata, "nftDomainTargets"); raw != "" {
		family := mdutil.GetInt(metadata, "echoFamily")
		if len(h.echoTargets) == 0 && h.echoTarget != "" {
			h.echoTargets = []string{h.echoTarget}
		}
		if h.nextHop != "" || family != 4 && family != 6 || json.Unmarshal([]byte(raw), &h.domains) != nil ||
			len(h.domains) < 1 || len(h.domains) > 4 || len(h.domains) != len(h.echoTargets) {
			return errors.New("invalid echo deployment")
		}
		for _, t := range h.domains {
			if t.Service == "" || t.Service+"_stun" != h.service || !t.Echo || t.Owner.Kind != "chain" || t.Family != family || len(t.IDs) == 0 {
				return errors.New("invalid echo column")
			}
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

func (h *probeHandler) lookup(index int, configured string) (string, func() bool, error) {
	if index < 0 || index >= len(h.domains) {
		return "", nil, errors.New("invalid echo index")
	}
	host, raw, err := net.SplitHostPort(configured)
	if err != nil {
		return "", nil, err
	}
	port, err := strconv.Atoi(raw)
	if err != nil {
		return "", nil, err
	}
	q := h.domains[index]
	coord := nftforward.DefaultCoordinator()
	ip, valid, err := coord.BindEchoTarget(q, host, port)
	if err != nil {
		return "", nil, err
	}
	return net.JoinHostPort(ip, raw), valid, nil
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
	var lookup stunprobe.TargetLookup
	if len(h.domains) > 0 {
		lookup = h.lookup
	}
	reply, err := stunprobe.RelayCheckedTargets(ctx, h.nextHop, h.echoTargets, h.echoTarget, packet[:n], h.key, h.echoKey, lookup)
	if err != nil || reply == nil {
		return err
	}
	_, err = conn.Write(reply)
	return err
}
