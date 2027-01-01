package authority

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"os"
	"sort"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	bolt "go.etcd.io/bbolt"
)

const (
	storeFormat = 2
	groupCount  = 16
	lockTimeout = 1200 * time.Millisecond
)

var (
	controlBucket = []byte("authority-v2")
	headKey       = []byte{0}
)

// The same signed identity is published once outside the DB and in every
// transactional head. It identifies an installation of this file, not its
// pathname or mtime. Backup and upgrade checks must match both.
type volume struct {
	Format  int
	ID      string
	Site    wire.Site
	Initial int64
	Origin  string
	Batch   string `json:",omitempty"`
}

func (v volume) valid() bool {
	return v.Format == storeFormat && len(v.ID) == 32 && v.Site.Valid() && v.Initial > 0 && wire.IsDigest(v.Origin)
}

type groupRef struct {
	Count int    `json:",omitempty"`
	Sum   string `json:",omitempty"`
}

// MAC(volume, run, version, metadata, ordered group commitments). Each
// group binds the exact sorted set of keys, their versions and contents.
type index struct {
	Volume volume
	Run    int64
	Meta   scalars
	Groups [groupCount + 1]groupRef
}

type database struct {
	db       *bolt.DB
	file     os.FileInfo
	identity volume
	tip      []byte
	manifest string
	// Testable transaction boundary. A non-nil error rolls back the batch,
	// including its version, before bbolt can make the transaction visible.
	beforeCommit func() error
}

func (d *Disk) Close() error {
	if d == nil || d.db == nil {
		return nil
	}
	db := d.db
	d.db = nil
	return db.Close()
}

func (d *Disk) openFile(path string, readOnly, create bool) error {
	if d.db != nil || create && readOnly {
		return wire.ErrInvalid
	}
	if create {
		f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if e != nil {
			return e
		}
		if e = f.Close(); e != nil {
			return e
		}
	} else {
		f, e := os.Lstat(path)
		if e != nil || !f.Mode().IsRegular() || f.Mode().Perm()&0077 != 0 || f.Size() < 4096 {
			return wire.ErrReconcile
		}
	}
	// Do not let the library recreate a missing live file after Lstat.
	opts := bolt.Options{ReadOnly: readOnly, Timeout: lockTimeout,
		OpenFile: func(name string, flag int, mode os.FileMode) (*os.File, error) {
			f, err := os.OpenFile(name, flag&^os.O_CREATE, mode)
			if err != nil {
				return nil, err
			}
			info, err := f.Stat()
			if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || !create && info.Size() < 4096 {
				_ = f.Close()
				return nil, wire.ErrReconcile
			}
			return f, nil
		}}
	db, e := bolt.Open(path, 0600, &opts)
	if e != nil {
		return fmt.Errorf("open control store: %w", e)
	}
	d.file, e = os.Lstat(path)
	if e != nil {
		_ = db.Close()
		return e
	}
	d.db = db
	return nil
}

func group(key string) byte {
	if key[0] == keepKey {
		return groupCount + 1
	}
	h := sha256.Sum256([]byte(key))
	return 1 + h[0]%groupCount
}
func slot(key string) []byte {
	return append([]byte{group(key)}, key...)
}
func sized(h hash.Hash, data []byte) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(data)))
	h.Write(n[:])
	h.Write(data)
}
func scanGroup(b *bolt.Bucket, id byte, version int64, rows map[string][]byte) (groupRef, error) {
	var g groupRef
	c := b.Cursor()
	h := sha256.New()
	for k, v := c.Seek([]byte{id}); k != nil && k[0] == id; k, v = c.Next() {
		if len(k) < 3 || len(v) <= 8 || group(string(k[1:])) != id {
			return g, wire.ErrReconcile
		}
		n := binary.BigEndian.Uint64(v)
		if n == 0 || n > uint64(version) {
			return g, wire.ErrReconcile
		}
		sized(h, k)
		sized(h, v)
		g.Count++
		if rows != nil {
			rows[string(k[1:])] = bytes.Clone(v[8:])
		}
	}
	if g.Count > 0 {
		g.Sum = hex.EncodeToString(h.Sum(nil))
	}
	return g, nil
}

func (d *Disk) header(tx *bolt.Tx) (*bolt.Bucket, index, []byte, error) {
	var h index
	k, _ := tx.Cursor().First()
	if !bytes.Equal(k, controlBucket) {
		return nil, h, nil, wire.ErrReconcile
	}
	if k, _ = tx.Cursor().Last(); !bytes.Equal(k, controlBucket) {
		return nil, h, nil, wire.ErrReconcile
	}
	b := tx.Bucket(controlBucket)
	if b == nil {
		return nil, h, nil, wire.ErrReconcile
	}
	k, _ = b.Cursor().Last()
	if len(k) == 0 || k[0] > groupCount+1 || k[0] == 0 && len(k) != 1 {
		return nil, h, nil, wire.ErrReconcile
	}
	raw := b.Get(headKey)
	if len(raw) <= sha256.Size {
		return nil, h, nil, wire.ErrReconcile
	}
	mac, body := raw[:sha256.Size], raw[sha256.Size:]
	if !hmac.Equal(mac, d.tag(StateFile, body)) || len(d.tip) > 0 && !hmac.Equal(mac, d.tip) || wire.Strict(body, &h) != nil ||
		h.Volume != d.identity || !h.Volume.valid() || h.Meta.Format != 1 || h.Meta.Site != h.Volume.Site || h.Meta.Version < h.Volume.Initial || h.Run < 0 || len(h.Meta.History.Current.Keep) > 0 {
		return nil, index{}, nil, wire.ErrReconcile
	}
	// No unprotected entries between the singleton head and group one.
	if k, _ = b.Cursor().Seek([]byte{0, 0}); k != nil && k[0] == 0 {
		return nil, h, nil, wire.ErrReconcile
	}
	return b, h, bytes.Clone(mac), nil
}

func (d *Disk) publish(b *bolt.Bucket, h index) ([]byte, error) {
	data, e := json.Marshal(h)
	if e != nil {
		return nil, e
	}
	mac := d.tag(StateFile, data)
	if e = b.Put(headKey, append(mac, data...)); e != nil {
		return nil, e
	}
	if d.beforeCommit != nil {
		if e = d.beforeCommit(); e != nil {
			return nil, e
		}
	}
	return mac, nil
}

// marshal before acquiring a write transaction. An unchanged wallet, root,
// or payload only incurs a lookup. Metadata and actual data commit together.
func (d *Disk) commitRows(s *Snapshot, expected int64, c changes) error {
	if d.db == nil || s.Site != d.identity.Site || expected != d.version || s.Version <= expected {
		return wire.ErrReconcile
	}
	changedManifest := d.manifest != s.History.Current.Digest
	if changedManifest && !c.history {
		return wire.ErrReconcile
	}
	rows, e := encodeChanges(s, c, changedManifest)
	if e != nil {
		return e
	}
	meta := metadata(s)
	var tip []byte
	e = d.db.Update(func(tx *bolt.Tx) error {
		var b *bolt.Bucket
		var h index
		var err error
		if expected == 0 {
			if s.Version != d.identity.Initial {
				return wire.ErrReconcile
			}
			if b, err = tx.CreateBucket(controlBucket); err != nil {
				return err
			}
			h.Volume = d.identity
		} else {
			b, h, _, err = d.header(tx)
			if err != nil {
				return err
			}
			if h.Meta.Version != expected || h.Run != d.run.Run || s.Version != expected+1 {
				return wire.ErrReconcile
			}
		}
		var dirty [groupCount + 1]bool
		keys := make([]string, 0, len(rows))
		for k, body := range rows {
			key := slot(k)
			prior := b.Get(key)
			if body == nil && prior == nil || len(prior) > 8 && bytes.Equal(prior[8:], body) {
				continue
			}
			dirty[key[0]-1] = true
			keys = append(keys, k)
		}
		for i, yes := range dirty {
			if !yes {
				continue
			}
			g, err := scanGroup(b, byte(i+1), expected, nil)
			if err != nil || g != h.Groups[i] {
				return wire.ErrReconcile
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			body := rows[k]
			if body == nil {
				err = b.Delete(slot(k))
			} else {
				v := binary.BigEndian.AppendUint64(nil, uint64(s.Version))
				err = b.Put(slot(k), append(v, body...))
			}
			if err != nil {
				return err
			}
		}
		for i, yes := range dirty {
			if !yes {
				continue
			}
			h.Groups[i], err = scanGroup(b, byte(i+1), s.Version, nil)
			if err != nil {
				return err
			}
		}
		h.Meta = meta
		tip, err = d.publish(b, h)
		return err
	})
	if e == nil {
		d.tip, d.version, d.manifest = tip, s.Version, s.History.Current.Digest
	}
	return e
}

// Copy data while the short read transaction owns the mmap. Decode and
// cross-check references afterwards. Never lend a bbolt value to callers.
func (d *Disk) load() (Snapshot, int64, error) {
	if d.db == nil {
		return Snapshot{}, 0, wire.ErrRestricted
	}
	rows := make(map[string][]byte)
	var head index
	var tag []byte
	e := d.db.View(func(tx *bolt.Tx) error {
		b, h, tip, err := d.header(tx)
		if err != nil {
			return err
		}
		for i, want := range h.Groups {
			g, e := scanGroup(b, byte(i+1), h.Meta.Version, rows)
			if e != nil || g != want {
				return wire.ErrReconcile
			}
		}
		head, tag = h, tip
		return nil
	})
	if e != nil {
		return Snapshot{}, 0, e
	}
	s := head.Meta.snapshot()
	for k, v := range rows {
		if e = decodeRecord(&s, k, v); e != nil {
			return Snapshot{}, 0, e
		}
	}
	if !s.History.valid(s.Site, s.Version) || s.LastTime <= 0 {
		return Snapshot{}, 0, wire.ErrReconcile
	}
	if len(d.tip) == 0 {
		d.tip, d.version, d.manifest = tag, s.Version, s.History.Current.Digest
	}
	return s, head.Run, nil
}

// Advance in the same file as the control data. Replacing only the run
// file with a previous clean seal must not allow a second offline start.
func (d *Disk) advance(run int64) error {
	var tag []byte
	e := d.db.Update(func(tx *bolt.Tx) error {
		b, h, _, err := d.header(tx)
		if err != nil {
			return err
		}
		if h.Run+1 != run || run <= 0 || h.Meta.Version != d.version {
			return wire.ErrReconcile
		}
		h.Run = run
		tag, err = d.publish(b, h)
		return err
	})
	if e == nil {
		d.tip = tag
	}
	return e
}

func (d *Disk) loadInto(dst *Snapshot) error {
	s, _, e := d.load()
	if e == nil {
		*dst = s
	}
	return e
}
