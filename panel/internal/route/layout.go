// Package route describes the persisted chain graph and node-side services.
// A logical edge can have multiple physical endpoints, especially when a
// relay uses a different port for each downstream suffix.
package route

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

type Row = store.Row
type Hop struct {
	NodeIDs []int64 `json:"nodeIds"`
}
type Stage struct {
	ID      int64  `json:"nodeId"`
	Name    string `json:"nodeName"`
	Host    string `json:"host"`
	Port    int    `json:"port"`
	Probe   int    `json:"stunPort,omitempty"`
	Service string `json:"endpointName,omitempty"`
	Suffix  string `json:"suffixKey,omitempty"`
}
type Path struct {
	Name        string   `json:"name"`
	Hops        []Stage  `json:"hops"`
	Available   bool     `json:"available"`
	Verified    bool     `json:"verified,omitempty"`
	ProbeTarget string   `json:"probeTarget,omitempty"`
	ActiveMS    *float64 `json:"activeTargetLatency,omitempty"`
	Warning     string   `json:"probeWarning,omitempty"`
	Active      string   `json:"activeTarget,omitempty"`
	PathPending bool     `json:"pathPending,omitempty"`
	PairPending bool     `json:"pairPending,omitempty"`
	Last        int64    `json:"lastProbeTime,omitempty"`
	Latency     *float64 `json:"latencyMs,omitempty"`
	Samples     []Row    `json:"probeSamples,omitempty"`
	Error       string   `json:"error,omitempty"`
}

func (p Path) Exit() Stage { return p.Hops[len(p.Hops)-1] }
func (p Path) IDs() []int64 {
	ids := make([]int64, len(p.Hops))
	for i, h := range p.Hops {
		ids[i] = h.ID
	}
	return ids
}

type Endpoint struct {
	Key         string  `json:"suffixKey"`
	ID          int64   `json:"nodeId"`
	Name        string  `json:"name"`
	UDP         string  `json:"udpServiceName,omitempty"`
	Port        int     `json:"port"`
	Probe       int     `json:"stunPort,omitempty"`
	Chain       string  `json:"chainName,omitempty"`
	Nodes       []int64 `json:"suffixNodeIds"`
	TargetPorts []int   `json:"targetPorts,omitempty"`
	DomainEcho  int     `json:"domainEchoPort,omitempty"`
	Details     Row     `json:"probe,omitempty"`
}
type Definition struct {
	Rule                                     Row
	Nodes                                    map[int64]Row
	ID, Entry                                int64
	Port, Timeout, Interval, Threshold, Echo int
	Groups                                   []Hop
	Targets, Hosts                           []string
	Protocol, Mode, Strategy                 string
	NFT                                      bool
}

func (d Definition) Multi() bool       { return len(d.Targets) > 1 }
func (d Definition) UDP() bool         { return d.Mode == "udp_echo" || d.Mode == "udp_stun" }
func (d Definition) Split() bool       { return d.NFT || d.Protocol == "udp" || d.Protocol == "quic" }
func (d Definition) Index() int        { return int(d.Rule.I("selected_path_index")) }
func (d Definition) EntryName() string { return fmt.Sprint("fc_", d.ID) }
func (d Definition) Members() []int64 {
	ids := []int64{d.Entry}
	for _, g := range d.Groups {
		ids = append(ids, g.NodeIDs...)
	}
	return ids
}
func (d Definition) Host(id int64) string { return strings.Trim(d.Nodes[id].S("server_ip"), "[]") }
func (d Definition) Name(id int64) string { return d.Nodes[id].S("name") }
func (d Definition) Service(h Stage) string {
	if h.Service != "" {
		return h.Service
	}
	return d.SingleName(h.ID)
}
func (d Definition) SingleName(n int64) string { return fmt.Sprintf("fcx_%d_%d", d.ID, n) }
func (d Definition) StunKey() string {
	return Hash(fmt.Sprintf("fluxchain-udp-stun:%d:%s", d.ID, d.Nodes[d.Entry].S("secret")))
}
func (d Definition) Echoes() []string {
	var endpoints []string
	for _, h := range d.Hosts {
		endpoints = append(endpoints, Addr(h, d.Echo))
	}
	return endpoints
}
func (d Definition) Measurement(target string) string {
	if d.Mode == "udp_stun" {
		return "stun.l.google.com:19302"
	}
	if d.Mode == "udp_echo" {
		h, _ := Split(target)
		return Addr(h, d.Echo)
	}
	return target
}
func Hash(s string) string { b := sha256.Sum256([]byte(s)); return hex.EncodeToString(b[:]) }
func Addr(host string, port int) string {
	return net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(port))
}
func Split(s string) (string, int) {
	host, p, _ := net.SplitHostPort(strings.TrimSpace(s))
	port, _ := strconv.Atoi(p)
	return host, port
}
func HostKey(s string) string {
	if a, e := netip.ParseAddr(s); e == nil {
		return a.Unmap().String()
	}
	return strings.ToLower(strings.TrimSuffix(s, "."))
}
func Key(s string) string { h, p := Split(s); return Addr(HostKey(h), p) }
func (d Definition) Target(s string) int {
	for i, v := range d.Targets {
		if Key(s) == Key(v) {
			return i
		}
	}
	return -1
}
func Encode(v any) string { b, _ := json.Marshal(v); return string(b) }
func Targets(f Row) []string {
	raw := f.S("remote_addr")
	if raw == "" && f.S("target_host") != "" {
		raw = Addr(f.S("target_host"), int(f.I("target_port")))
	}
	var list []string
	used := map[string]bool{}
	for _, v := range strings.Split(raw, ",") {
		v = strings.TrimSpace(v)
		k := Key(v)
		if v != "" && !used[k] {
			list = append(list, v)
			used[k] = true
		}
	}
	return list
}
func Define(r Row, nodes map[int64]Row) (Definition, error) {
	d := Definition{Rule: r, Nodes: nodes, ID: r.I("id"), Entry: r.I("in_node_id"), Port: int(r.I("in_port")), Timeout: int(r.I("probe_timeout_ms")), Interval: int(r.I("probe_interval_ms")), Threshold: int(r.I("switch_threshold_ms")), Echo: int(r.I("udp_echo_port")), Targets: Targets(r), Protocol: r.S("protocol"), Strategy: r.S("strategy"), Mode: r.S("probe_mode"), NFT: r.S("chain_engine") == "nftables"}
	if wire.Decode([]byte(r.S("hops_json")), &d.Groups) != nil || len(d.Groups) == 0 || len(d.Targets) == 0 {
		return d, errors.New("转发链配置不完整")
	}
	seen := map[string]bool{}
	for _, addr := range d.Targets {
		h, p := Split(addr)
		if h == "" || p < 1 || p > 65535 {
			return d, errors.New("目标地址无效")
		}
		if key := HostKey(h); !seen[key] {
			seen[key] = true
			d.Hosts = append(d.Hosts, h)
		}
	}
	if d.Strategy == "" || !d.Multi() {
		d.Strategy = "fifo"
	}
	if d.Mode == "" {
		d.Mode = "tcp"
	}
	if d.Echo == 0 {
		d.Echo = 19302
	}
	if d.Timeout == 0 {
		d.Timeout = 3000
	}
	if d.Interval == 0 {
		d.Interval = 300000
	}
	if d.Threshold == 0 {
		d.Threshold = 1000
	}
	if _, e := Count(d.Groups); e != nil {
		return d, e
	}
	return d, nil
}

// Check multiplication before expansion. Bound intermediate paths and
// serialized endpoint references so an invalid order cannot exhaust the panel.
func Count(groups []Hop) (int, error) {
	n := 1
	for _, h := range groups {
		if len(h.NodeIDs) == 0 {
			return 0, errors.New("跳点为空")
		}
		if n > 65535/len(h.NodeIDs) {
			return 0, errors.New("候选路径组合超出容量")
		}
		n *= len(h.NodeIDs)
	}
	if len(groups) == 0 || n > 262144/len(groups) {
		return 0, errors.New("路径端点数量超出容量")
	}
	return n, nil
}
func Combination(groups []Hop, i int) []int64 {
	if i < 0 {
		return nil
	}
	ids := make([]int64, len(groups))
	for j := len(groups) - 1; j >= 0; j-- {
		list := groups[j].NodeIDs
		if len(list) == 0 {
			return nil
		}
		ids[j] = list[i%len(list)]
		i /= len(list)
	}
	if i != 0 {
		return nil
	}
	return ids
}
func Remap(old, next Definition) int {
	if old.Entry != next.Entry || len(old.Groups) != len(next.Groups) {
		return 0
	}
	ids := Combination(old.Groups, old.Index())
	if paths, err := ReadPaths(old.Rule); err == nil && old.Index() >= 0 && old.Index() < len(paths) {
		ids = paths[old.Index()].IDs()
	}
	if len(ids) != len(next.Groups) {
		return 0
	}
	n := 0
	for i, id := range ids {
		g := next.Groups[i].NodeIDs
		j := slices.Index(g, id)
		if j < 0 {
			return 0
		}
		n = n*len(g) + j
	}
	return n
}
func ReadPaths(f Row) ([]Path, error) {
	var paths []Path
	e := wire.Decode([]byte(f.S("paths_json")), &paths)
	if e != nil {
		return nil, e
	}
	for _, p := range paths {
		if len(p.Hops) == 0 {
			return nil, errors.New("路径缺失跳点")
		}
	}
	return paths, nil
}
func Suffix(ids []int64) string {
	var b strings.Builder
	for i, n := range ids {
		if i > 0 {
			b.WriteByte('_')
		}
		b.WriteString(strconv.FormatInt(n, 10))
	}
	return b.String()
}

type Layout struct {
	Definition
	Paths     []Path
	Endpoints []*Endpoint
	ByKey     map[string]*Endpoint
}

func (l Layout) Selected() int {
	if i := l.Index(); i >= 0 && i < len(l.Paths) {
		return i
	}
	return 0
}
func (l Layout) Next(ep *Endpoint) *Endpoint {
	if len(ep.Nodes) <= 1 {
		return nil
	}
	return l.ByKey[Suffix(ep.Nodes[1:])]
}
func (l Layout) Find(h Stage) *Endpoint {
	if h.Suffix == "" {
		return l.ByKey[fmt.Sprint(h.ID)]
	}
	return l.ByKey[h.Suffix]
}
func (l Layout) PortData() Row {
	data := Row{}
	if !l.Split() {
		for _, ep := range l.Endpoints {
			data[ep.Key] = ep.Port
		}
		return data
	}
	data["format"] = 2
	data["endpoints"] = l.Endpoints
	if l.NFT {
		data["format"] = 3
		data["engine"] = "nftables"
		data["entry"] = Row{"nodeId": l.Entry, "host": l.Host(l.Entry), "port": l.Port}
		data["retiredPorts"] = Row{}
		data["draining"] = []any{}
		return data
	}
	if l.Mode == "udp_echo" {
		data["echoHostCount"] = len(l.Hosts)
	}
	return data
}
func (l Layout) TargetPort(h Stage, target int) int {
	if ep := l.Find(h); ep != nil && target >= 0 && target < len(ep.TargetPorts) {
		return ep.TargetPorts[target]
	}
	return h.Port
}
func Load(d Definition) (Layout, error) {
	l := Layout{Definition: d, ByKey: map[string]*Endpoint{}}
	var e error
	l.Paths, e = ReadPaths(d.Rule)
	if e != nil {
		return l, e
	}
	var data Row
	invalid := errors.New("已保存的转发链端点无效")
	if wire.Decode([]byte(d.Rule.S("endpoint_ports_json")), &data) != nil {
		return l, invalid
	}
	if data.Has("endpoints") {
		if wire.Convert(data["endpoints"], &l.Endpoints) != nil {
			return l, invalid
		}
	} else {
		for _, id := range d.Members()[1:] {
			key := fmt.Sprint(id)
			if p := int(data.I(key)); p > 0 {
				l.Endpoints = append(l.Endpoints, &Endpoint{Key: key, ID: id, Name: d.SingleName(id), Nodes: []int64{id}, Port: p})
			}
		}
	}
	for _, ep := range l.Endpoints {
		if ep == nil || ep.Key == "" || l.ByKey[ep.Key] != nil || ep.ID <= 0 || ep.Port <= 0 || len(ep.Nodes) == 0 || ep.Nodes[0] != ep.ID {
			return l, invalid
		}
		l.ByKey[ep.Key] = ep
	}
	for _, p := range l.Paths {
		for _, h := range p.Hops {
			ep := l.Find(h)
			if ep == nil || ep.ID != h.ID || ep.Port != h.Port {
				return l, invalid
			}
		}
	}
	return l, nil
}

// Allocate chooses a port per node or per distinct suffix. Index -1 denotes
// the separate probe port. Positive indices are per-target nftables ports.
func Allocate(d Definition, port func(int64, string, int) (int, error)) (Layout, error) {
	l := Layout{Definition: d, ByKey: map[string]*Endpoint{}}
	count, e := Count(d.Groups)
	if e != nil {
		return l, e
	}
	for i := 0; i < count; i++ {
		ids := Combination(d.Groups, i)
		p := Path{Name: fmt.Sprintf("fcroute_%d_%d", d.ID, i)}
		for j, id := range ids {
			suffix := ids[j:]
			if !d.Split() {
				suffix = ids[j : j+1]
			}
			key := Suffix(suffix)
			ep := l.ByKey[key]
			if ep == nil {
				n, err := port(id, key, 0)
				if err != nil {
					return l, err
				}
				ep = &Endpoint{Key: key, ID: id, Port: n, Name: d.SingleName(id), Nodes: slices.Clone(suffix)}
				if d.Split() {
					hash := Hash(key)
					ep.Name = fmt.Sprintf("fcx_%d_%s", d.ID, hash)
					if d.Protocol == "udp" || d.NFT {
						ep.UDP = ep.Name + "_udp"
					}
					if !d.NFT && len(suffix) > 1 {
						ep.Chain = fmt.Sprintf("fcstage_%d_%s", d.ID, hash)
					}
					if d.NFT || d.Protocol == "udp" && d.UDP() {
						ep.Probe, err = port(id, key, -1)
						if err != nil {
							return l, err
						}
					}
					if d.NFT {
						ep.Details = Row{"kind": d.Mode, "port": ep.Probe, "service": ep.Name + "_probe"}
					}
					if d.NFT && d.Strategy == "latency" && d.Multi() {
						ep.TargetPorts = []int{n}
						for t := 1; t < len(d.Targets); t++ {
							x, err := port(id, key, t)
							if err != nil {
								return l, err
							}
							ep.TargetPorts = append(ep.TargetPorts, x)
						}
					}
				}
				l.Endpoints = append(l.Endpoints, ep)
				l.ByKey[key] = ep
			}
			stage := Stage{ID: id, Name: d.Name(id), Host: d.Host(id), Port: ep.Port}
			if d.Split() {
				stage.Suffix = key
				stage.Service = ep.Name
				if j == 0 || d.NFT {
					stage.Probe = ep.Probe
				}
			}
			p.Hops = append(p.Hops, stage)
		}
		l.Paths = append(l.Paths, p)
	}
	return l, nil
}
