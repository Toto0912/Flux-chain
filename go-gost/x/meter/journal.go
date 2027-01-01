// Package meter stores one append-only account of node measurements for both
// engines. Neither the sampler nor the persistence path performs network I/O.
package meter

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/internal/durable"
)

var (
	ErrStorage  = errors.New("计量存储不可用")
	ErrWater    = errors.New("计量存储空间不足")
	ErrUnknown  = errors.New("计量证据不完整")
	ErrStopped  = errors.New("计量流已结束")
	ErrDraining = errors.New("排空代不再调价")
	ErrEnvelope = errors.New("计量单段超过请求体上限")
)

const (
	indexFile = "meter.current"
	keyFile   = ".meter.key"
	reserve   = 8 << 20
)

type manifest struct {
	Format     int
	Generation uint64
	Site       wire.Site
	Checkpoint string
}
type journal struct {
	dir string
	manifest
	key      []byte
	wal      *os.File
	sequence uint64
	last     string
	size     int64
	fault    error
	// Scan only after recovery, never in a read-only inspector.
	openedAt uint64
	discover bool
	obsolete []uint64
	// Used in tests at the durable write and manifest switch boundaries.
	hook  func(string) error
	space func(string) (uint64, error)
}

func (j *journal) step(phase string) error {
	if j.hook != nil {
		return j.hook(phase)
	}
	return nil
}
func (j *journal) path(n string) string { return filepath.Join(j.dir, n) }
func (j *journal) file(g uint64, kind string) string {
	return j.path(fmt.Sprintf("meter-%016x.%s", g, kind))
}
func (j *journal) tag(domain string, b []byte) string {
	h := hmac.New(sha256.New, j.key)
	h.Write([]byte(domain))
	h.Write([]byte{0})
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}
func (j *journal) frame(domain string, b []byte) []byte {
	return append([]byte(j.tag(domain, b)+" "), b...)
}
func (j *journal) verify(domain string, b []byte) ([]byte, error) {
	if len(b) < 65 || b[64] != ' ' || !hmac.Equal(b[:64], []byte(j.tag(domain, b[65:]))) {
		return nil, ErrUnknown
	}
	return b[65:], nil
}
func (j *journal) label() string { return fmt.Sprintf("%d/%d/%s", j.Generation, j.sequence+1, j.last) }
func (j *journal) applyFrame(row []byte, apply func([]byte) error) error {
	patch, e := j.verify(j.label(), row)
	if e != nil {
		return e
	}
	if e = apply(patch); e != nil {
		return e
	}
	j.last = string(row[:64])
	j.sequence++
	return nil
}
func (j *journal) append(raw []byte) error {
	if j.fault != nil || j.wal == nil {
		return ErrStorage
	}
	if e := j.step("before-append"); e != nil {
		return e
	}
	line := append(j.frame(j.label(), raw), '\n')
	_, e := j.wal.Write(line)
	if e == nil {
		e = j.wal.Sync()
	}
	if e != nil {
		j.fault = e
		return errors.Join(ErrStorage, e)
	}
	j.last = string(line[:64])
	j.sequence++
	j.size += int64(len(line))
	return nil
}
func (j *journal) readCheckpoint(m manifest) (*checkpoint, error) {
	signed, e := os.ReadFile(j.file(m.Generation, "gz"))
	if e != nil {
		return nil, e
	}
	if m.Checkpoint != j.tag("checkpoint", signed) {
		return nil, ErrUnknown
	}
	z, e := gzip.NewReader(bytes.NewReader(signed))
	if e != nil {
		return nil, e
	}
	defer z.Close()
	data, e := io.ReadAll(z)
	if e != nil {
		return nil, e
	}
	var result checkpoint
	if json.Unmarshal(data, &result) != nil || result.Site != m.Site || result.Streams == nil {
		return nil, ErrUnknown
	}
	return &result, nil
}

// Open never falls back to an earlier checkpoint. allowNew must come from a
// verified new site or an explicit migration with a fresh ledger.
func Open(dir string, site wire.Site, allowNew bool) (*Book, error) {
	return loadBook(dir, site, allowNew, false)
}

// Inspect authenticates an exported checkpoint and its complete WAL
// without granting the inspector a writable descriptor.
func Inspect(dir string, site wire.Site) ([]State, string, error) {
	b, err := loadBook(dir, site, false, true)
	if err != nil {
		return nil, "", err
	}
	defer b.Close()
	// The panel can be exactly one receipt ahead when an ACK was lost.
	// Only the matching durable packet can prove that position.
	positions := b.All()
	for i := range positions {
		x := &positions[i]
		p := b.Streams[x.Meter.Stream.Key()].Out
		if p == nil {
			continue
		}
		delta, e := p.Cost()
		if e != nil {
			return nil, "", e
		}
		charged, e := x.Cursor.Charged.Plus(delta)
		if e != nil {
			return nil, "", e
		}
		x.Sent = &wire.Cursor{Stream: p.Meter.Stream, Seq: p.Seq, Digest: p.Digest, Raw: p.RawEnd, Charged: charged, Final: p.StreamFinal}
	}
	return positions, b.Reference(), nil
}
func loadBook(dir string, site wire.Site, allowNew, readOnly bool) (*Book, error) {
	if !site.Valid() {
		return nil, wire.ErrInvalid
	}
	j := &journal{dir: dir, space: freeBytes}
	b := &Book{journal: j, checkpoint: checkpoint{Site: site, Streams: map[string]*stream{}}, estimates: map[string]wire.Position{}, failed: map[string]error{}}
	if allowNew {
		if e := os.MkdirAll(dir, 0700); e != nil {
			return nil, e
		}
	}
	key, e := os.ReadFile(j.path(keyFile))
	if errors.Is(e, os.ErrNotExist) && allowNew {
		files, e := os.ReadDir(dir)
		if e != nil || len(files) != 0 {
			return nil, ErrUnknown
		}
		j.key = make([]byte, 32)
		if _, e = rand.Read(j.key); e != nil {
			return nil, e
		}
		if e = durable.Atomic(j.path(keyFile), j.key); e != nil {
			return nil, e
		}
		if e = b.compact(); e != nil {
			return nil, e
		}
		return b, nil
	}
	if e != nil || len(key) != 32 {
		return nil, ErrUnknown
	}
	j.key = key
	raw, e := os.ReadFile(j.path(indexFile))
	if e != nil {
		return nil, e
	}
	payload, e := j.verify(indexFile, raw)
	if e != nil || json.Unmarshal(payload, &j.manifest) != nil || j.Site != site || j.Format != 1 || j.Generation == 0 {
		return nil, ErrUnknown
	}
	state, e := j.readCheckpoint(j.manifest)
	if e != nil {
		return nil, e
	}
	b.checkpoint = *state
	j.last = j.Checkpoint
	flags := os.O_RDWR | os.O_APPEND
	if readOnly {
		flags = os.O_RDONLY
	}
	f, e := os.OpenFile(j.file(j.Generation, "wal"), flags, 0600)
	if e != nil {
		return nil, e
	}
	rd := bufio.NewReader(f)
	for {
		line, err := rd.ReadBytes('\n')
		if errors.Is(err, io.EOF) && len(line) == 0 {
			break
		}
		if err != nil || len(line) < 66 || j.applyFrame(line[:len(line)-1], b.replay) != nil {
			f.Close()
			return nil, fmt.Errorf("%w: %s 第 %d 帧不完整或校验失败（偏移 %d），请核对原计量证据，勿直接截断", ErrUnknown, filepath.Base(j.file(j.Generation, "wal")), j.sequence+1, j.size)
		}
		j.size += int64(len(line))
	}
	if e = b.check(); e != nil {
		f.Close()
		return nil, e
	}
	j.wal = f
	if !readOnly {
		// Older compacted books kept the previous sample time after a
		// closed rebase. Normalize only a matching, still-paused zero base.
		for _, v := range b.Streams {
			if v.Meter.Engine == "nftables" && !v.Running && v.Stop == nil && v.Gap == nil &&
				len(v.Origins) > 0 && v.Physical == (wire.Position{}) {
				last := v.Origins[len(v.Origins)-1]
				if last.At > v.At && last.After == v.Physical && last.Raw == v.Raw {
					v.At, v.AtError = last.At, 0
				}
			}
		}
		j.openedAt = j.Generation
		j.discover = j.Generation >= 3
	}
	return b, nil
}
func (j *journal) enough() bool {
	free, e := j.space(j.dir)
	return e == nil && free > reserve+uint64(j.size)
}
func (b *Book) check() error {
	for k, v := range b.Streams {
		if v == nil || v.Meter.Stream.Key() != k || !v.Meter.Valid() || v.Meter.Stream.Site != b.Site || !v.Price.Valid() || !v.Raw.Covers(v.Cursor.Raw) {
			return ErrUnknown
		}
		if !v.validRateRefs() {
			return ErrUnknown
		}
		if v.Out != nil && (v.Out.Validate() != nil || v.Out.Seq != v.Cursor.Seq+1 || v.Out.Meter != v.Meter || v.Out.RawStart != v.Cursor.Raw) {
			return ErrUnknown
		}
		n := v.Cursor.Raw
		for _, s := range v.Pending {
			var e error
			if v.Meter.Engine == "gost" {
				n, e = n.Plus(s.Sample.Raw)
			} else if s.Sample.Raw.Covers(n) {
				n = s.Sample.Raw
			} else {
				return ErrUnknown
			}
			if e != nil {
				return e
			}
		}
		if n != v.Raw {
			return ErrUnknown
		}
	}
	return nil
}
func (b *Book) compact() error {
	j := b.journal
	started := time.Now()
	defer func() {
		if elapsed := time.Since(started); elapsed >= 500*time.Millisecond {
			var final int
			for _, s := range b.Streams {
				if s.Cursor.Final {
					final++
				}
			}
			slog.Warn("meter checkpoint duration", "elapsed", elapsed, "streams", len(b.Streams), "terminal", final)
		}
	}()
	if j.fault != nil {
		return ErrStorage
	}
	if !j.enough() {
		return ErrWater
	}
	if e := b.check(); e != nil {
		return e
	}
	gen := j.Generation + 1
	candidate := b.checkpointCandidate()
	data, e := json.Marshal(candidate)
	if e != nil {
		return e
	}
	var packed bytes.Buffer
	z, _ := gzip.NewWriterLevel(&packed, gzip.BestSpeed)
	if _, e = z.Write(data); e != nil {
		return e
	}
	if e = z.Close(); e != nil {
		return e
	}
	m := manifest{Format: 1, Generation: gen, Site: b.Site, Checkpoint: j.tag("checkpoint", packed.Bytes())}
	if e = durable.Atomic(j.file(gen, "gz"), packed.Bytes()); e != nil {
		return e
	}
	restored, e := j.readCheckpoint(m)
	if e != nil {
		return e
	}
	again, e := json.Marshal(restored)
	if e != nil || !bytes.Equal(again, data) {
		return ErrUnknown
	}
	if e = durable.Atomic(j.file(gen, "wal"), nil); e != nil {
		return e
	}
	f, e := os.OpenFile(j.file(gen, "wal"), os.O_RDWR|os.O_APPEND, 0600)
	if e != nil {
		return e
	}
	if e = j.step("before-manifest"); e != nil {
		f.Close()
		return e
	}
	payload, e := json.Marshal(m)
	if e != nil {
		f.Close()
		return e
	}
	if e = durable.Atomic(j.path(indexFile), j.frame(indexFile, payload)); e != nil {
		j.fault = e
		f.Close()
		return e
	}
	if j.wal != nil {
		j.wal.Close()
	}
	j.wal, j.manifest, j.sequence, j.size, j.last = f, m, 0, 0, m.Checkpoint
	b.checkpoint = candidate
	if e = j.step("after-manifest"); e != nil {
		return e
	}
	// The manifest has been atomically installed and directory-synced.
	// Cleanup cannot invalidate it. Keep the previous generation and retry
	// only our own obsolete files on a subsequent successful checkpoint.
	b.cleanup(true)
	return nil
}
func (b *Book) Compact() error { b.mu.Lock(); defer b.mu.Unlock(); return b.compact() }
func (b *Book) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.journal.wal == nil {
		return nil
	}
	e := b.journal.wal.Close()
	b.journal.wal = nil
	return e
}

// HistoryStats reports live records and the current compressed checkpoint.
// The file predates any later WAL frames. A missing size is reported as -1.
type HistoryStats struct {
	Active, Terminal, Gaps                     int
	Origins, UnverifiedOrigins, Rates, Prices  int
	WaitingACK, WaitingWallet, WaitingRecovery int
	SnapshotBytes, WALBytes                    int64
}

// History does not sample counters, confirm debt or open a writer.
func (b *Book) History() HistoryStats {
	b.mu.Lock()
	j := b.journal
	path := j.file(j.Generation, "gz")
	st := HistoryStats{SnapshotBytes: -1, WALBytes: j.size}
	for k, v := range b.Streams {
		switch {
		case v.Gap != nil:
			st.Gaps++
		case v.Cursor.Final:
			st.Terminal++
		default:
			st.Active++
		}
		st.Origins += len(v.Origins)
		// Report only the missing prerequisite. Never infer coverage from
		// this read-only sample, even when the positions agree.
		for _, point := range v.Origins[v.coveredOrigins:] {
			st.UnverifiedOrigins++
			switch {
			case v.Gap != nil || b.failed[k] != nil || j.fault != nil || v.Carry != (wire.Position{}) || point.At > v.At:
				st.WaitingRecovery++
			case v.Cursor.Seq == 0 || !v.Cursor.Raw.Covers(point.Raw):
				st.WaitingACK++
			default:
				st.WaitingWallet++
			}
		}
		st.Rates += len(v.Rates)
		st.Prices += len(v.Prices)
	}
	b.mu.Unlock()
	if info, err := os.Stat(path); err == nil {
		st.SnapshotBytes = info.Size()
	}
	return st
}

func (b *Book) Reference() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.journal.last
}
