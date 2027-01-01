package authority

import (
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/Toto0912/Flux-chain/shared/handoff"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/meter"
)

type Audit = handoff.Backup

func CheckBackup(dir string, inv wire.Startup) (Audit, error) {
	var out Audit
	s, r, e := readEvidence(dir)
	if e != nil {
		return out, errors.New("控制库、提交标志、运行记录或配套密钥不匹配")
	}
	site := s.Site
	if inv.State != "present" || inv.Pending != 0 || inv.InstanceID != site.InstanceID {
		return out, errors.New("节点实例、内核状态、配套密钥或未决操作待核实")
	}
	if r.Run < 1 || !r.Sealed || r.Version != s.Version || r.Snapshot != wire.Fingerprint("sealed", s) {
		return out, errors.New("未取得与当前控制库匹配的正常停机封存记录")
	}
	if s.KernelRef == "" || s.KernelRef != inv.InventoryDigest {
		return out, errors.New("内核状态与停机封存版本不一致")
	}
	streams, ledger, e := meter.Inspect(filepath.Join(dir, "meter"), site)
	if e != nil {
		return out, errors.New("计量密钥、检查点、日志或游标不匹配")
	}
	if r.Ledger == "" || r.Ledger != ledger {
		return out, errors.New("计量记录与封存终点不一致")
	}
	out = Audit{Progress: s.History.reply(site, "PROGRESS"), Site: site, Run: r.Run, StoppedAt: r.At, Version: s.Version, ModeEpoch: s.ModeEpoch, Snapshot: r.Snapshot, Ledger: r.Ledger, Kernel: s.KernelRef}
	if marker, err := os.ReadFile(filepath.Join(dir, RestoreFile)); err == nil {
		out.Set, _ = strings.CutPrefix(strings.TrimSpace(string(marker)), "restore=")
	} else if !os.IsNotExist(err) {
		return Audit{}, errors.New("无法读取本机还原标记")
	}
	out.Resources = make(map[string]handoff.PermitPosition, len(s.Records))
	for key, v := range s.Records {
		a := v.Authority
		if key != a.Scope.Key() || a.Scope.Object.Site != site {
			return Audit{}, errors.New("授权归属或资源标识不匹配")
		}
		f := s.Floors[a.Scope.Owner.Key()]
		mode := s.Modes[a.Scope.Owner.Key()]
		out.Resources[wire.Fingerprint("authority-key", key)] = handoff.PermitPosition{
			Scope: wire.Fingerprint("backup-scope", a.Scope), Revision: a.Permit.AuthorityRev,
			Policy: a.Scope.PolicyEpoch, Mode: max(a.Permit.ModeEpoch, mode.Epoch), Denied: f.DeniedThrough,
			Floor: f.PolicyEpoch, Stopped: v.Expired || v.Stopped, Frozen: mode.Frozen,
		}
	}
	for _, x := range streams {
		if x.Running {
			return Audit{}, errors.New("停机后计量流仍标为运行中")
		}
		out.Streams = append(out.Streams, handoff.StreamPosition{Stream: x.Meter.Stream, Identity: wire.Fingerprint("backup-meter", x.Meter), Cursor: x.Cursor, Sent: x.Sent, Raw: x.Raw, Pending: x.Pending, Gap: x.Gap != nil, Ended: x.Ended})
	}
	sort.Slice(out.Streams, func(i, j int) bool { return out.Streams[i].Stream.Key() < out.Streams[j].Stream.Key() })
	return out, nil
}
