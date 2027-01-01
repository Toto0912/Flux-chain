// Package protocol owns the v2 control transport. Business identifiers survive
// reconnects. Session identifiers and delivery identifiers never do.
package protocol

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	Major            = 2
	Version          = "2"
	Socket           = "/node/v2/ws"
	Config           = "/node/v2/flow/config"
	Upload           = "/node/v2/flow/upload"
	Usage            = "/node/v2/flow/usage"
	SecretHeader     = "X-Node-Secret"
	ProtocolHeader   = "X-FluxChain-Protocol"
	NodeHeader       = "X-FluxChain-Node-Id"
	SessionHeader    = "X-FluxChain-Session-Id"
	EncryptionHeader = "X-FluxChain-Encrypted"
	DNSHeader        = "X-FluxChain-Nft-Dns-Refresh"
	RequestHeader    = "X-FluxChain-Request-Id"
	CommandLimit     = 2 << 20
	ReplyLimit       = 256 << 10
	SegmentLimit     = 8192
	Window           = time.Minute
)

var ErrListen = errors.New("无法绑定目标监听端口，请检查端口占用和监听地址")
var ErrInvalid = errors.New("invalid FluxChain v2 frame")

func ID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

func Single(h http.Header, k string) string {
	a := h.Values(k)
	if len(a) != 1 || len(a[0]) > 1024 || strings.TrimSpace(a[0]) != a[0] || strings.Contains(a[0], ",") {
		return ""
	}
	return a[0]
}

type Session struct {
	NodeID int64  `json:"nodeId"`
	ID     string `json:"controlSession"`
	DNS    int    `json:"dnsRefreshSeconds"`
}

func (s Session) Headers() http.Header {
	h := make(http.Header)
	h.Set(NodeHeader, strconv.FormatInt(s.NodeID, 10))
	h.Set(ProtocolHeader, Version)
	h.Set(SessionHeader, s.ID)
	h.Set(EncryptionHeader, "1")
	h.Set(DNSHeader, strconv.Itoa(s.DNS))
	return h
}

func ReadSession(h http.Header) (Session, error) {
	var s Session
	s.NodeID, _ = strconv.ParseInt(Single(h, NodeHeader), 10, 64)
	s.ID = Single(h, SessionHeader)
	s.DNS, _ = strconv.Atoi(Single(h, DNSHeader))
	if _, err := hex.DecodeString(s.ID); err != nil || s.NodeID <= 0 || len(s.ID) != 32 || s.DNS < 30 || s.DNS > 3600 || Single(h, ProtocolHeader) != Version || Single(h, EncryptionHeader) != "1" {
		return Session{}, ErrInvalid
	}
	return s, nil
}

// Startup is a read-only inventory. A missing or unreadable identity must
// never synthesize a new instance as evidence for a previous deployment.
type Startup struct {
	Survey          *Survey  `json:"-"`
	InstanceID      string   `json:"instanceId,omitempty"`
	State           string   `json:"state"`
	Services        []string `json:"services,omitempty"`
	Pending         int      `json:"pending,omitempty"`
	Resources       int      `json:"resources,omitempty"`
	InventoryDigest string   `json:"inventoryDigest,omitempty"`
}
type Hello struct {
	Session
	Major     int      `json:"wireMajor"`
	Challenge string   `json:"challenge"`
	Agent     string   `json:"agent"`
	HTTP      int      `json:"http"`
	TLS       int      `json:"tls"`
	Socks     int      `json:"socks"`
	Features  []string `json:"features"`
	Startup   Startup  `json:"startup"`
}
type Admission struct {
	History bool              `json:"authorityHistoryV1,omitempty"`
	Policy  *ProtectionPolicy `json:"policy,omitempty"`
	// Compact reconnect floor. This can only restrict a previously issued
	// permit. The normal per-resource stop RPC still requires a real receipt.
	DeniedThrough  map[string]int64 `json:"deniedThrough,omitempty"`
	ServerTime     int64            `json:"serverTime,omitempty"`
	InstallationID string           `json:"installationId,omitempty"`
	Scope          *AdmissionScope  `json:"scope,omitempty"`
	Session
	Major     int    `json:"wireMajor"`
	Challenge string `json:"challenge"`
	Active    bool   `json:"active"`
	Batch     string `json:"batch,omitempty"`
	// Explicit allow-list for stored GOST service names. Empty means none.
	Services []string `json:"services"`
}
type Ready struct {
	Progress   *ReclaimReceipt `json:"authorityProgress,omitempty"`
	History    bool            `json:"authorityHistoryV1,omitempty"`
	InstanceID string          `json:"instanceId,omitempty"`
	Session
	Major     int    `json:"wireMajor"`
	Challenge string `json:"challenge"`
	Active    bool   `json:"active"`
}

func (h Hello) Validate(s Session) error {
	if h.HTTP < 0 || h.HTTP > 1 || h.TLS < 0 || h.TLS > 1 || h.Socks < 0 || h.Socks > 1 || h.Major != Major || h.Session != s || len(h.Challenge) != 32 || h.Agent == "" || len(h.Agent) > 96 || len(h.Features) > 128 || h.Startup.State == "" {
		return ErrInvalid
	}
	if !Has(h.Features, "encryptedCommands", "pauseReceipts", "protocolStateV1") {
		return fmt.Errorf("%w: missing mandatory capability", ErrInvalid)
	}
	return nil
}
func (a Admission) Validate(h Hello) error {
	if a.History && (!a.Active || a.Scope == nil || !Has(h.Features, HistoryCapability)) || a.Active && a.Scope != nil && !a.History {
		return ErrRestricted
	}
	for k, v := range a.DeniedThrough {
		if !a.Active || a.Scope == nil || k == "" || v <= 0 {
			return ErrInvalid
		}
	}
	if a.Scope != nil && (!a.Scope.Valid() || a.Scope.State != "RECONCILING" || a.InstallationID == "" || len(a.Services) > 0) {
		return ErrInvalid
	}
	if a.Active && a.ServerTime <= 0 || a.Major != Major || a.Session != h.Session || a.Challenge != h.Challenge || !a.Active && len(a.Services) > 0 {
		return ErrInvalid
	}
	return nil
}

type Report struct {
	Major    int             `json:"wireMajor"`
	Type     string          `json:"type"`
	ID       string          `json:"requestId"`
	Session  string          `json:"controlSession"`
	IssuedAt int64           `json:"issuedAt"`
	Data     json.RawMessage `json:"data"`
}

func NewReport(s, kind string, data json.RawMessage) Report {
	return Report{Major, kind, ID(), s, time.Now().UnixMilli(), data}
}
func Timely(issued int64, now time.Time) bool {
	return issued >= now.Add(-Window).UnixMilli() && issued <= now.Add(Window).UnixMilli()
}
func (r Report) Validate(s, kind string) error {
	if r.Major != Major || s == "" || s != r.Session || kind != r.Type || len(r.ID) != 32 || !Timely(r.IssuedAt, time.Now()) || len(r.Data) == 0 || bytes.Equal(r.Data, []byte("null")) {
		return ErrInvalid
	}
	return nil
}

func Encode(c *AESCrypto, v any, limit int) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	b, err = c.Envelope(b)
	if err != nil {
		return nil, err
	}
	if len(b) > limit {
		return nil, fmt.Errorf("%w: frame too large", ErrInvalid)
	}
	return b, nil
}
func Open(c *AESCrypto, b []byte, limit int) ([]byte, error) {
	var e struct {
		Encrypted bool   `json:"encrypted"`
		Data      string `json:"data"`
		Timestamp int64  `json:"timestamp"`
	}
	if c == nil || len(b) > limit || json.Unmarshal(b, &e) != nil || !e.Encrypted || e.Timestamp <= 0 {
		return nil, ErrInvalid
	}
	body, err := c.Decrypt(e.Data)
	if err != nil {
		return nil, ErrInvalid
	}
	return body, nil
}

// UseNumber preserves revisions and opaque 64-bit identifiers when handlers
// decode plugin-specific configuration after validating the envelope.
func Decode(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	if err := d.Decode(v); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return ErrInvalid
	}
	return nil
}
func Unseal(c *AESCrypto, b []byte, limit int, v any) error {
	body, err := Open(c, b, limit)
	if err != nil {
		return err
	}
	return Decode(body, v)
}
