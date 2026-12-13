package relay

import (
	"crypto/hmac"
	"encoding/base64"
	"github.com/go-gost/relay"
	"github.com/go-gost/x/internal/util/segment"
	"net"
)

// SegmentAck never sends CONNECT or a destination address.
func SegmentAck(conn net.Conn, request, want []byte) error {
	enc := base64.RawURLEncoding
	req := relay.Request{Version: relay.Version1, Cmd: segment.Command, Features: []relay.Feature{
		&relay.UserAuthFeature{Username: "FCS1", Password: enc.EncodeToString(request)},
	}}
	if _, err := req.WriteTo(conn); err != nil {
		return err
	}
	var resp relay.Response
	if _, err := resp.ReadFrom(conn); err != nil {
		return err
	}
	if resp.Version != relay.Version1 || resp.Status != relay.StatusOK || len(resp.Features) != 1 {
		return segment.Invalid
	}
	feature, ok := resp.Features[0].(*relay.AddrFeature)
	if !ok || !hmac.Equal([]byte(feature.Host), []byte(enc.EncodeToString(want))) {
		return segment.Invalid
	}
	return nil
}
