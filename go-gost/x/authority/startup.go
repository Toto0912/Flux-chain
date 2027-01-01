package authority

import (
	"crypto/hmac"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func private(path string) bool {
	st, e := os.Lstat(path)
	return e == nil && st.Mode().IsRegular() && st.Mode().Perm()&0077 == 0
}

func (d *Disk) identify() error {
	if !private(d.path(KeyFile)) || !private(d.path(ManifestFile)) || !private(d.path(RunFile)) {
		return wire.ErrReconcile
	}
	k, e := os.ReadFile(d.path(KeyFile))
	if e != nil || len(k) != 32 {
		return wire.ErrReconcile
	}
	d.key = k
	if d.read(ManifestFile, &d.identity) != nil || !d.identity.valid() {
		return wire.ErrReconcile
	}
	return nil
}

func (d *Disk) checkFiles() error {
	other := Disk{dir: d.dir}
	var r runRecord
	current, e := os.Lstat(d.path(StateFile))
	if e != nil || d.file == nil || !os.SameFile(current, d.file) || !private(d.path(StateFile)) ||
		other.identify() != nil || !hmac.Equal(d.key, other.key) || other.identity != d.identity ||
		other.read(RunFile, &r) != nil || r != d.run {
		return wire.ErrReconcile
	}
	return nil
}

func (d *Disk) validRun(r runRecord, s Snapshot, run int64) bool {
	return r.Format == storeFormat && r.Volume == d.identity.ID && r.Site == s.Site && r.Run >= 0 && r.Run <= run &&
		r.Version >= d.identity.Initial && r.Version <= s.Version && r.At > 0 &&
		(r.Run > 0 && r.Boot != "" || r.Run == 0 && !r.Sealed && r.Version == d.identity.Initial)
}

// An offline check never consumes a seal or creates a file. A live node
// has the single writer handle and supplies its own migration evidence.
func readEvidence(dir string) (Snapshot, runRecord, error) {
	d := Disk{dir: dir}
	if e := d.identify(); e != nil {
		return Snapshot{}, runRecord{}, e
	}
	if e := d.openFile(d.path(StateFile), true, false); e != nil {
		return Snapshot{}, runRecord{}, e
	}
	defer d.Close()
	s, run, e := d.load()
	if e != nil || d.read(RunFile, &d.run) != nil || !d.validRun(d.run, s, run) || d.run.Run != run || d.checkFiles() != nil {
		return Snapshot{}, runRecord{}, wire.ErrReconcile
	}
	return s, d.run, nil
}

func (d *Disk) admit(opts Startup) error {
	if _, e := os.Lstat(d.path(KeyFile)); !errors.Is(e, os.ErrNotExist) || !opts.Initialize {
		if d.identify() != nil || d.identity.Site != opts.Site {
			return wire.ErrReconcile
		}
		return nil
	}
	// No auto-initialization on a damaged, legacy, interrupted or restored set.
	for _, file := range []string{StateFile, StateFile + ".new", RunFile, RunFile + ".bak", ManifestFile, ManifestFile + ".pending", legacyFile, legacyFile + ".bak", "meter.wal", "meter.json"} {
		if _, e := os.Lstat(d.path(file)); !errors.Is(e, os.ErrNotExist) {
			return wire.ErrReconcile
		}
	}
	d.key = make([]byte, 32)
	if _, err := rand.Read(d.key); err != nil {
		return err
	}
	f, err := os.OpenFile(d.path(KeyFile), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(d.key); err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	s := NewSnapshot(opts.Site)
	s.Version = 1
	s.LastTime = opts.Now
	d.identity = newVolume(s, "")
	if err = d.prepare(s); err != nil {
		return err
	}
	if err = os.Rename(d.path(StateFile+".new"), d.path(StateFile)); err != nil {
		return err
	}
	if err = SyncDir(d.dir); err != nil {
		return err
	}
	return d.activate(opts.Now)
}

func newVolume(s Snapshot, batch string) volume {
	return volume{Format: storeFormat, ID: wire.ID(), Site: s.Site, Initial: s.Version, Origin: wire.Fingerprint("sealed", s), Batch: batch}
}

// Both a first installation and an offline conversion re-open the fully
// synchronized temporary database before publication on the same filesystem.
func (d *Disk) prepare(s Snapshot) error {
	if !d.identity.valid() || d.identity.Site != s.Site || s.Version != d.identity.Initial ||
		wire.Fingerprint("sealed", s) != d.identity.Origin {
		return wire.ErrInvalid
	}
	tmp := d.path(StateFile + ".new")
	w := Disk{dir: d.dir, key: d.key, database: database{identity: d.identity}}
	if err := w.openFile(tmp, false, true); err != nil {
		return err
	}
	err := w.commitRows(&s, 0, allKeys(&s))
	if e := w.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = SyncDir(filepath.Dir(tmp)); err != nil {
		return err
	}
	return d.checkInitial(tmp)
}

func (d *Disk) checkInitial(path string) error {
	w := Disk{dir: d.dir, key: d.key, database: database{identity: d.identity}}
	if e := w.openFile(path, true, false); e != nil {
		return e
	}
	copy, run, e := w.load()
	if err := w.Close(); err != nil {
		return err
	}
	if e != nil || run != 0 || copy.Version != d.identity.Initial || wire.Fingerprint("sealed", copy) != d.identity.Origin {
		return wire.ErrReconcile
	}
	return nil
}

func (d *Disk) activate(at int64) error {
	r := runRecord{Format: storeFormat, Volume: d.identity.ID, Site: d.identity.Site, Version: d.identity.Initial, At: at}
	if err := d.save(RunFile, r); err != nil {
		return err
	}
	return d.save(ManifestFile, d.identity)
}

// StartupProgress is read-only. A machine waiting for time synchronization
// must not present an empty recovery history or consume the clean-stop seal.
func StartupProgress(dir string, site wire.Site) (wire.ReclaimReceipt, error) {
	if !site.Valid() {
		return wire.ReclaimReceipt{}, wire.ErrInvalid
	}
	fresh := true
	for _, name := range []string{KeyFile, ManifestFile, StateFile, RunFile, RestoreFile, legacyFile} {
		if _, e := os.Lstat(filepath.Join(dir, name)); !errors.Is(e, os.ErrNotExist) {
			fresh = false
			break
		}
	}
	if fresh {
		return wire.ReclaimReceipt{Site: site, Result: "PROGRESS"}, nil
	}
	data, _, e := readEvidence(dir)
	if e != nil || data.Site != site {
		return wire.ReclaimReceipt{}, wire.ErrReconcile
	}
	return data.History.reply(site, "PROGRESS"), nil
}
