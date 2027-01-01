package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Only while a local node handoff is in progress. The sole operation is
// evidence of an already running instance. It cannot issue or renew a grant.
// The migration CLI holds the exclusive handoff lock throughout the check.
const (
	NodeHandoffDir = "/var/lib/fluxchain-migration/node"
	challengeFile  = ".verify-control"
	answerFile     = ".verify-result"
)

// The CLI has authenticated this exact progress record and has verified the
// systemd unit and executable. Tie the observation to that record, not just
// to a stable node id. The short timeout concerns this local exchange only.
type MigrationCheck struct {
	Batch, Phase, Progress, Build, Instance string
	Node, PID                               int64
}

type challenge struct {
	MigrationCheck
	Site             wire.Site
	ID, Volume, Boot string
	Run, Sent        int64
}
type observation struct {
	Challenge   challenge
	Version, At int64
}

func marker(area string) string {
	path := filepath.Join(area, "in-progress")
	if !private(path) {
		return ""
	}
	raw, e := os.ReadFile(path)
	batch := strings.TrimSpace(string(raw))
	if e != nil || !wire.ValidBatch(batch) {
		return ""
	}
	return batch
}
func (q MigrationCheck) current(area string) bool {
	if !wire.ValidBatch(q.Batch) || marker(area) != q.Batch || q.Node <= 0 || q.PID <= 0 || q.Instance == "" ||
		!h.Digest(q.Progress) || !h.Digest(q.Build) || (q.Phase != h.Commit && q.Phase != h.Complete) {
		return false
	}
	dir := filepath.Join(area, q.Batch)
	st, err := os.Lstat(dir)
	if err != nil || !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return false
	}
	path := filepath.Join(dir, "progress.json")
	if !private(path) {
		return false
	}
	var v struct {
		Journal struct {
			Batch, Phase string
			Role         int64
			Package      h.Release
			Agent        struct{ NewInstance string }
		}
		Signature string
	}
	raw, e := os.ReadFile(path)
	if e != nil || wire.Decode(raw, &v) != nil {
		return false
	}
	j := v.Journal
	return v.Signature == q.Progress && j.Role == q.Node && j.Phase == q.Phase && j.Batch == q.Batch && j.Agent.NewInstance == q.Instance && j.Package.Files["gost-linux-"+runtime.GOARCH] == q.Build
}
func (q challenge) matches(v volume, r runRecord) bool {
	return q.ID != "" && q.Site == v.Site && q.Node == v.Site.NodeID && q.Instance == v.Site.InstanceID && q.Volume == v.ID &&
		r.Format == storeFormat && r.Volume == v.ID && r.Site == v.Site && r.Boot == q.Boot && r.Run == q.Run && q.Run > 0 && !r.Sealed
}

func clearCheck(d *Disk) error {
	for _, name := range []string{challengeFile, answerFile, challengeFile + ".bak", answerFile + ".bak"} {
		if err := os.Remove(d.path(name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// CheckRunning never opens the writer's database, even for a read transaction.
func CheckRunning(ctx context.Context, dir, area string, expected MigrationCheck) (wire.Site, error) {
	var empty wire.Site
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	d := Disk{dir: dir}
	if !expected.current(area) || d.identify() != nil || d.read(RunFile, &d.run) != nil {
		return empty, wire.ErrReconcile
	}
	q := challenge{MigrationCheck: expected, Site: d.identity.Site, Volume: d.identity.ID, Boot: d.run.Boot, Run: d.run.Run, ID: wire.ID(), Sent: time.Now().UnixMilli()}
	boot, e := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if e != nil || q.Boot != strings.TrimSpace(string(boot)) || !q.matches(d.identity, d.run) {
		return empty, wire.ErrReconcile
	}
	box := &Disk{dir: filepath.Join(area, q.Batch), key: d.key, write: Atomic}
	if clearCheck(box) != nil {
		return empty, wire.ErrReconcile
	}
	defer clearCheck(box)
	if e := ctx.Err(); e != nil {
		return empty, e
	}
	if e := box.save(challengeFile, q); e != nil {
		return empty, e
	}
	poll := time.NewTicker(80 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return empty, ctx.Err()
		case <-poll.C:
			var v observation
			e := box.read(answerFile, &v)
			if errors.Is(e, os.ErrNotExist) {
				continue
			}
			var after runRecord
			if e != nil || v.Challenge != q || v.At < q.Sent || v.At > time.Now().UnixMilli() || v.Version < d.run.Version ||
				d.read(RunFile, &after) != nil || after != d.run || !q.current(area) || ctx.Err() != nil {
				return empty, wire.ErrReconcile
			}
			if e = clearCheck(box); e != nil {
				return empty, e
			}
			return q.Site, nil
		}
	}
}

func currentExecutable() string {
	f, e := os.Open("/proc/self/exe")
	if e != nil {
		return ""
	}
	defer f.Close()
	digest := sha256.New()
	if _, e = io.Copy(digest, f); e != nil {
		return ""
	}
	return hex.EncodeToString(digest.Sum(nil))
}

func (m *Manager) confirmLive(area string, q challenge) (observation, error) {
	var empty observation
	now := time.Now().UnixMilli()
	if q.PID != int64(os.Getpid()) || q.Sent > now || now-q.Sent > 20000 || !q.current(area) || q.Build != currentExecutable() {
		return empty, wire.ErrReconcile
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.disk
	if d.failed || d.db == nil || !q.matches(d.identity, d.run) || d.checkFiles() != nil {
		return empty, wire.ErrReconcile
	}
	s, n, e := d.load()
	if e != nil || s.Site != q.Site || s.Version != d.version || n != d.run.Run || s.Version != m.data.Version {
		return empty, wire.ErrReconcile
	}
	return observation{Challenge: q, At: time.Now().UnixMilli(), Version: s.Version}, nil
}

func (m *Manager) ServeMigration(ctx context.Context) { m.serveMigration(ctx, NodeHandoffDir) }
func (m *Manager) serveMigration(ctx context.Context, area string) {
	batch := marker(area)
	if batch == "" {
		return
	}
	box := &Disk{dir: filepath.Join(area, batch), key: m.disk.key, write: Atomic}
	poll := time.NewTicker(250 * time.Millisecond)
	defer poll.Stop()
	var last string
	for {
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
			if marker(area) != batch {
				return
			}
			var q challenge
			if !private(box.path(challengeFile)) || box.read(challengeFile, &q) != nil || q.Batch != batch || q.ID == last {
				continue
			}
			v, e := m.confirmLive(area, q)
			if e != nil {
				continue
			}
			var current challenge
			if ctx.Err() != nil || !q.current(area) || box.read(challengeFile, &current) != nil || current != q {
				continue
			}
			if box.save(answerFile, v) == nil {
				last = q.ID
				if box.read(challengeFile, &current) != nil || current != q {
					_ = os.Remove(box.path(answerFile))
				}
			}
		}
	}
}
