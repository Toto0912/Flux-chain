//go:build linux

package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/go-gost/x/authority"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const home = "/var/lib/fluxchain-migration"
const manifest = "handoff-2.0.0.json"

type journal struct {
	Archive []superseded
	Rounds  map[int64]h.Round
	h.Site
	Role                                         int64
	Host, Root, Manifest                         string
	Package                                      h.Release
	Phase                                        string
	Started                                      int64
	Isolation, Approval, Flows, Review, Decision string
	Partial                                      bool
	Pending                                      *h.Request
	Server                                       *deployment
	Agent                                        *nodeFacts
	Frozen                                       *h.Frozen
	Requests                                     map[string]map[int64]h.Request
	Receipts                                     map[string]map[int64]h.Result
	Conflicts                                    map[string][]h.Result
	History                                      []event
}
type event struct {
	At           int64
	Step, Action string
	Node         int64
}
type sealed struct {
	Journal   journal
	Signature string
}
type session struct {
	*journal
	area, dir, bundle string
	key               string
	keys              map[int64]string
}

var diskFailure = errors.New("本机记录无法安全落盘，请核实磁盘后续做")

func now() int64 { return time.Now().UnixMilli() }
func (j journal) sign(key string) string {
	m := hmac.New(sha256.New, []byte(key))
	m.Write([]byte("fluxchain/local-migration/v2/" + h.Hash(j)))
	return hex.EncodeToString(m.Sum(nil))
}
func roleHome(panel bool) string {
	if panel {
		return filepath.Join(home, "panel")
	}
	return authority.NodeHandoffDir
}
func (s *session) record(what string, role int64) error {
	s.History = append(s.History, event{now(), s.Phase, what, role})
	if e := saveJSON(filepath.Join(s.dir, "progress.json"), sealed{*s.journal, s.sign(s.key)}); e != nil {
		return errors.Join(diskFailure, e)
	}
	return nil
}
func (s *session) advance(phase string) error {
	s.Phase = phase
	return s.record("intent", s.Role)
}
func (s *session) begin(j journal) error {
	if !j.Site.Valid() || s.key == "" || j.Root == "" || j.Host == "" || j.Release != h.Hash(j.Package) {
		return h.ErrMismatch
	}
	dir := filepath.Join(s.area, j.Batch)
	if e := os.Mkdir(dir, 0700); e != nil {
		return fmt.Errorf("拒绝覆盖已有批次 %s，请核实当前步骤", j.Batch)
	}
	if e := syncDir(s.area); e != nil {
		return e
	}
	s.journal = &j
	s.dir = dir
	s.Started = now()
	s.Requests = map[string]map[int64]h.Request{}
	s.Receipts = map[string]map[int64]h.Result{}
	s.Conflicts = map[string][]h.Result{}
	if e := s.advance(h.Ready); e != nil {
		return e
	}
	if e := save(filepath.Join(s.area, "in-progress"), []byte(s.Batch+"\n")); e != nil {
		return errors.Join(diskFailure, e)
	}
	return nil
}
func (s *session) resume(root, host, release, manifestHash string, panel bool) error {
	marker := filepath.Join(s.area, "in-progress")
	b, e := data(marker)
	if e != nil {
		return e
	}
	batch := strings.TrimSpace(string(b))
	if !wire.ValidBatch(batch) {
		return h.ErrMismatch
	}
	s.dir = filepath.Join(s.area, batch)
	var f sealed
	if e = readJSON(filepath.Join(s.dir, "progress.json"), &f); e != nil {
		return fmt.Errorf("缺少原批次记录 %s，保持隔离并核实原件: %w", batch, e)
	}
	j := &f.Journal
	if s.key == "" || !hmac.Equal([]byte(j.sign(s.key)), []byte(f.Signature)) || !j.Site.Valid() || j.Batch != batch || j.Root != root || j.Host != host || j.Manifest != manifestHash || j.Release != release || j.Release != h.Hash(j.Package) || panel != (j.Role == 0) {
		return errors.New("本机主体、安装目录、构建或原批次不符，请使用原发行包继续")
	}
	s.journal = j
	return nil
}
func (s *session) closePhase(phase string) error {
	if e := s.advance(phase); e != nil {
		return e
	}
	if e := save(filepath.Join(s.area, "last-"+phase), []byte(s.Batch+"\n")); e != nil {
		return e
	}
	if e := os.Remove(filepath.Join(s.area, "in-progress")); e != nil {
		return e
	}
	return syncDir(s.area)
}
func (s *session) emit(step string, role int64, value any) error {
	path := filepath.Join(s.dir, "outbox", step)
	if e := privateDir(path); e != nil {
		return e
	}
	file := filepath.Join(path, fmt.Sprintf("%s-%s-%d.json", s.Batch, step, role))
	if e := saveJSON(file, value); e != nil {
		return e
	}
	fmt.Println("交接文件", file)
	return nil
}
func (s *session) roles() []int64 {
	list := make([]int64, 0, len(s.keys))
	for n := range s.keys {
		list = append(list, n)
	}
	sort.Slice(list, func(i, j int) bool { return list[i] < list[j] })
	return list
}
func (s *session) missing(step string) []int64 {
	var list []int64
	for _, n := range s.roles() {
		if _, ok := s.Receipts[step][n]; !ok {
			list = append(list, n)
		}
	}
	return list
}
func (s *session) have(step string) bool {
	return len(s.keys) > 0 && len(s.missing(step)) == 0 && len(s.Conflicts) == 0
}
func (s *session) setRequest(r h.Request) error {
	if s.Requests[r.Step] == nil {
		s.Requests[r.Step] = map[int64]h.Request{}
	}
	if other, ok := s.Requests[r.Step][r.Node]; ok && other != r {
		return h.ErrMismatch
	}
	s.Requests[r.Step][r.Node] = r
	return nil
}
func (s *session) put(x h.Result) {
	if s.Receipts[x.Request.Step] == nil {
		s.Receipts[x.Request.Step] = map[int64]h.Result{}
	}
	s.Receipts[x.Request.Step][x.Request.Node] = x
}
func (s *session) checkPackage() error {
	if s.Package.Check() != nil || s.Package.Version != h.Version || s.Release != h.Hash(s.Package) {
		return h.ErrMismatch
	}
	if e := expect(filepath.Join(s.bundle, manifest), s.Manifest); e != nil {
		return e
	}
	me, e := procDigest("/proc/self/exe")
	if e != nil || me != s.Package.Files["flux-migrate-linux-"+runtime.GOARCH] {
		return errors.New("运行中的逐机工具与固定清单不同")
	}
	var issues []error
	for name, sum := range s.Package.Files {
		if filepath.Base(name) != name || name == "." || name == ".." || !h.Digest(sum) {
			return h.ErrMismatch
		}
		if name == imagesFile {
			continue
		}
		if e := expect(filepath.Join(s.bundle, name), sum); e != nil {
			issues = append(issues, e)
		}
	}
	return errors.Join(issues...)
}
func (s *session) pin(root, releaseID string, panel bool) (bool, error) {
	host, e := hostID(root)
	if e != nil {
		return false, e
	}
	if e = expect(filepath.Join(s.bundle, manifest), releaseID); e != nil {
		return false, errors.New("缺少独立校验过的 v2.0.0 发行清单，请核实 SHA256SUMS")
	}
	var pkg h.Release
	if e = readJSON(filepath.Join(s.bundle, manifest), &pkg); e != nil {
		return false, e
	}
	marker := filepath.Join(s.area, "in-progress")
	_, e = os.Lstat(marker)
	existing := !os.IsNotExist(e)
	if existing {
		if e = s.resume(root, host, h.Hash(pkg), releaseID, panel); e != nil {
			return true, e
		}
	} else {
		s.journal = &journal{Site: h.Site{Release: h.Hash(pkg)}, Root: root, Host: host, Package: pkg, Manifest: releaseID}
	}
	return existing, s.checkPackage()
}
