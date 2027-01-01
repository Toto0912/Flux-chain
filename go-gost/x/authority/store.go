// Package authority owns the node's durable control records. It does not
// delegate recovery decisions to an engine or infer them from a config file.
package authority

import (
	"bytes"
	"crypto/hmac"

	"crypto/sha256"
	"encoding/json"
	"errors"
	"github.com/go-gost/x/internal/durable"
	"os"
	"path/filepath"
	"time"

	"github.com/Toto0912/Flux-chain/shared/decision"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const (
	StateFile    = "authority.db"
	ManifestFile = "authority-store.json"
	legacyFile   = "authority.json"
	KeyFile      = ".authority.key"
	RunFile      = "authority-run.json"
	// RestoreFile travels with an exported node snapshot. Its presence
	// vetoes offline admission even when the old shutdown was sealed.
	RestoreFile = ".require-online"
)

// On a clean restart include both wall time and the last measured
// interval. A positive panel offset must also shorten the remaining TTL.
type MeterBounds struct{ LowOffset, HighOffset int64 }

func (v *MeterBounds) upper(wall int64) int64 {
	if v == nil {
		return wall
	}
	return wall + max(0, v.HighOffset)
}

type Snapshot struct {
	History                      History
	Pending                      map[string]Attempt            `json:",omitempty"`
	Successes                    map[string]decision.Successes `json:",omitempty"`
	Stops                        map[string]wire.Applied       `json:",omitempty"`
	Policy                       *wire.ProtectionPolicy        `json:",omitempty"`
	CapCeilings                  map[int64]uint64              `json:",omitempty"`
	Modes                        map[string]ModeState          `json:",omitempty"`
	KernelRef                    string                        `json:",omitempty"`
	Measured                     *MeterBounds                  `json:",omitempty"`
	Bundles                      map[string]Prepared           `json:",omitempty"`
	Protected                    map[int64]Protection          `json:",omitempty"`
	Restrictions                 map[string]wire.Restriction   `json:",omitempty"`
	Format                       int
	Site                         wire.Site
	Version, LastTime, ModeEpoch int64
	Steps                        decision.AppliedSteps
	Floors                       map[string]decision.Floor
	Records                      map[string]decision.Record
	Wallets                      map[int64]wire.Wallet
}
type runRecord struct {
	Volume                 string `json:",omitempty"`
	Version                int64  `json:",omitempty"`
	LocalAt                int64  `json:",omitempty"`
	Format                 int
	Site                   wire.Site
	Run                    int64
	Sealed                 bool
	Snapshot, Ledger, Boot string
	At                     int64
}
type Disk struct {
	database
	version        int64
	dir            string
	key            []byte
	run            runRecord
	failed         bool
	previousClosed bool
	// Write errors leave the previous signed files intact. Recovery requires
	// a matching sealed record; it never falls back to a backup silently.
	write func(string, []byte) error
}

func Atomic(path string, b []byte) error { return durable.Atomic(path, b) }
func SyncDir(path string) error          { return durable.SyncDir(path) }
func NewSnapshot(site wire.Site) Snapshot {
	return Snapshot{Format: 1, Site: site, Records: map[string]decision.Record{}, Wallets: map[int64]wire.Wallet{}, Floors: map[string]decision.Floor{}}
}
func (d *Disk) path(name string) string { return filepath.Join(d.dir, name) }

type signed struct {
	Body json.RawMessage
	MAC  []byte
}

func (d *Disk) tag(name string, b []byte) []byte {
	mac := hmac.New(sha256.New, d.key)
	mac.Write([]byte(name + "\x00"))
	mac.Write(b)
	return mac.Sum(nil)
}
func (d *Disk) read(name string, v any) error {
	data, err := os.ReadFile(d.path(name))
	if err != nil {
		return err
	}
	var s signed
	if wire.Strict(data, &s) != nil || !hmac.Equal(s.MAC, d.tag(name, s.Body)) || wire.Strict(s.Body, v) != nil {
		return wire.ErrReconcile
	}
	return nil
}
func (d *Disk) save(name string, v any) error {
	body, e := json.Marshal(v)
	if e != nil {
		return e
	}
	data, e := json.Marshal(signed{body, d.tag(name, body)})
	if e != nil {
		return e
	}
	if old, err := os.ReadFile(d.path(name)); err == nil {
		if bytes.Equal(old, data) {
			return nil
		}
		if e = d.write(d.path(name+".bak"), old); e != nil {
			return e
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return d.write(d.path(name), data)
}

type Startup struct {
	Site         wire.Site
	Boot, Ledger string
	Now          int64
	// Initialize only with a confirmed installation and an empty directory.
	Initialize, ClockTrusted, Restored bool
}

// Compare wall time with wall time. At and LastTime include the
// conservative panel offset, which can exceed a quick local restart.
func (r runRecord) timeConfirmed(s Snapshot, opts Startup) bool {
	if !opts.ClockTrusted || opts.Now < r.LocalAt {
		return false
	}
	upper := opts.Now
	if r.LocalAt > 0 {
		upper = s.Measured.upper(opts.Now)
	}
	return max(r.At, s.LastTime) <= upper
}

// Open consumes the one-use clean stop marker before returning permission
// to restore. An unclean shutdown retains the snapshot for reconciliation.
func Open(dir string, opts Startup) (*Disk, Snapshot, bool, error) {
	d := &Disk{dir: dir, write: Atomic}
	fail := func(e error) (*Disk, Snapshot, bool, error) { _ = d.Close(); return nil, Snapshot{}, false, e }
	if !opts.Site.Valid() || opts.Now <= 0 || opts.Boot == "" {
		return fail(wire.ErrInvalid)
	}
	_, err := os.Lstat(d.path(RestoreFile))
	restored := err == nil
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fail(err)
	}
	if restored {
		opts.Restored = true
	}
	if opts.Restored {
		opts.Initialize = false
	}
	if err = d.admit(opts); err != nil {
		return fail(err)
	}
	if err = d.openFile(d.path(StateFile), false, false); err != nil {
		return fail(err)
	}
	s, run, err := d.load()
	if err != nil || s.Site != opts.Site {
		return fail(wire.ErrReconcile)
	}
	var previous runRecord
	if d.read(RunFile, &previous) != nil || !d.validRun(previous, s, run) || previous.Run > run {
		return fail(wire.ErrReconcile)
	}
	d.previousClosed = previous.Run == run && previous.Sealed && previous.Version == s.Version && previous.Snapshot == wire.Fingerprint("sealed", s) && opts.Ledger != "" && previous.Ledger == opts.Ledger
	allow := d.previousClosed && !opts.Restored && previous.timeConfirmed(s, opts)
	d.run = runRecord{Format: storeFormat, Volume: d.identity.ID, Version: s.Version, Site: s.Site, Run: run + 1, Boot: opts.Boot, At: max(previous.At, s.LastTime, opts.Now)}
	if err = d.advance(d.run.Run); err != nil {
		return fail(err)
	}
	if err = d.save(RunFile, d.run); err != nil {
		return fail(err)
	}
	// A restored set is ineligible before and after a failure to consume
	// its one-use flag. Losing either write can only tighten admission.
	if restored {
		if err = os.Remove(d.path(RestoreFile)); err != nil {
			return fail(err)
		}
		if err = SyncDir(dir); err != nil {
			return fail(err)
		}
	}
	d.version = s.Version
	return d, s, allow, nil
}

// VerifiedShutdown is accounting evidence only. Open's third return
// value is the stricter offline restoration decision.
func (d *Disk) VerifiedShutdown() bool { return d.previousClosed }

// Commit is only used with the manager lock held.
func (d *Disk) commit(s *Snapshot, now, expected int64, delta changes) error {
	if s.Version != expected || expected != d.version || s.Site != d.run.Site && d.run.Site.Valid() {
		return wire.ErrReconcile
	}
	if d.run.Sealed || d.failed {
		return wire.ErrRestricted
	}
	next := *s
	next.Version++
	next.LastTime = max(s.LastTime, now)
	if err := d.commitRows(&next, expected, delta); err != nil {
		d.failed = true
		return err
	}
	d.version = next.Version
	*s = next
	return nil
}
func (d *Disk) Seal(s Snapshot, ledger string, now int64) error {
	if d.failed || d.run.Sealed || ledger == "" || s.Site != d.run.Site || now < max(s.LastTime, d.run.At) {
		return wire.ErrRestricted
	}
	for _, r := range s.Steps.Results {
		if r.Result == "PENDING" {
			return wire.ErrReconcile
		}
	}
	saved, run, err := d.load()
	if err != nil || run != d.run.Run || d.checkFiles() != nil || wire.Fingerprint("sealed", saved) != wire.Fingerprint("sealed", s) {
		return wire.ErrReconcile
	}
	r := d.run
	r.Sealed = true
	r.Version = s.Version
	r.At = now
	if s.Measured != nil {
		r.LocalAt = time.Now().UnixMilli()
	}
	r.Ledger = ledger
	r.Snapshot = wire.Fingerprint("sealed", s)
	if err := d.save(RunFile, r); err != nil {
		d.failed = true
		return err
	}
	d.run = r
	return d.Close()
}

// The panel clock sample anchors the monotonic clock for this process.
// A wall clock correction can only bring a deadline forward.
type Clock struct {
	At                  time.Time
	Lower, Upper, Floor int64
}

func (c Clock) Now(t time.Time) int64 {
	return max(c.Floor, c.Upper+t.Sub(c.At).Milliseconds(), t.UnixMilli())
}
