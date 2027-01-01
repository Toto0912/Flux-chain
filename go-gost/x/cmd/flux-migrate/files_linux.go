//go:build linux

// Command flux-migrate is a local operator process. It never connects to
// another host or starts a daemon. Only the signed files in outbox travel.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Toto0912/Flux-chain/shared/handoff"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

func privateDir(dir string) error {
	if e := os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	real, e := filepath.EvalSymlinks(dir)
	fi, err := os.Lstat(dir)
	if e != nil || real != dir || err != nil || !fi.IsDir() || fi.Mode().Perm()&0077 != 0 || fi.Sys().(*syscall.Stat_t).Uid != 0 {
		return fmt.Errorf("工作区须为 root 独占的实际目录 %s", dir)
	}
	return nil
}

func syncDir(dir string) error {
	f, e := os.Open(dir)
	if e != nil {
		return e
	}
	defer f.Close()
	return f.Sync()
}

// A journal entry, a staged executable and a backup have the same durability
// requirements. Incomplete temporary files are never valid input.
func install(path string, mode os.FileMode, write func(io.Writer) error) error {
	dir := filepath.Dir(path)
	if fi, e := os.Lstat(path); e == nil && !fi.Mode().IsRegular() {
		return fmt.Errorf("目标不是普通文件 %s", path)
	} else if e != nil && !os.IsNotExist(e) {
		return e
	}
	f, e := os.CreateTemp(dir, ".flux-")
	if e != nil {
		return e
	}
	tmp := f.Name()
	defer func() { f.Close(); os.Remove(tmp) }()
	if e = write(f); e != nil {
		return e
	}
	if e = f.Chmod(mode); e != nil {
		return e
	}
	if e = f.Sync(); e != nil {
		return e
	}
	if e = f.Close(); e != nil {
		return e
	}
	if e = os.Rename(tmp, path); e != nil {
		return e
	}
	return syncDir(dir)
}

func save(path string, b []byte) error {
	return install(path, 0600, func(w io.Writer) error { _, e := w.Write(b); return e })
}
func saveJSON(path string, v any) error {
	b, e := json.MarshalIndent(v, "", "  ")
	if e != nil {
		return e
	}
	return save(path, append(b, '\n'))
}
func regular(path string) (*os.File, error) {
	f, e := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if e != nil {
		return nil, e
	}
	fi, e := f.Stat()
	if e != nil || !fi.Mode().IsRegular() {
		f.Close()
		return nil, fmt.Errorf("拒绝非普通文件 %s", path)
	}
	return f, nil
}
func data(path string) ([]byte, error) {
	f, e := regular(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, (32<<20)+1))
	if e != nil || len(b) > 32<<20 {
		return nil, fmt.Errorf("文件读取失败或过大 %s", path)
	}
	return b, nil
}
func readJSON(path string, v any) error {
	b, e := data(path)
	if e != nil {
		return e
	}
	if wire.Strict(b, v) != nil {
		return fmt.Errorf("文件格式不符 %s", filepath.Base(path))
	}
	return nil
}
func digestReader(r io.Reader) (string, error) {
	d := sha256.New()
	if _, e := io.Copy(d, r); e != nil {
		return "", e
	}
	return hex.EncodeToString(d.Sum(nil)), nil
}
func digest(path string) (string, error) {
	f, e := regular(path)
	if e != nil {
		return "", e
	}
	defer f.Close()
	return digestReader(f)
}
func procDigest(path string) (string, error) {
	f, e := os.Open(path)
	if e != nil {
		return "", e
	}
	defer f.Close()
	return digestReader(f)
}
func expect(path, sum string) error {
	v, e := digest(path)
	if e != nil || !handoff.Digest(sum) || v != sum {
		return fmt.Errorf("缺少文件或校验失败 %s", filepath.Base(path))
	}
	return nil
}
func copyChecked(from, to, sum string, mode os.FileMode) error {
	f, e := regular(from)
	if e != nil {
		return e
	}
	defer f.Close()
	return install(to, mode, func(w io.Writer) error {
		d, e := digestReader(io.TeeReader(f, w))
		if e != nil {
			return e
		}
		if !handoff.Digest(sum) || d != sum {
			return fmt.Errorf("原件已变化 %s", filepath.Base(from))
		}
		return nil
	})
}
func lock(dir string) (*os.File, error) {
	if e := privateDir(dir); e != nil {
		return nil, e
	}
	f, e := os.OpenFile(filepath.Join(dir, "lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0600)
	if e != nil {
		return nil, e
	}
	if syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		f.Close()
		return nil, errors.New("本机同一角色已有迁入进程，请回到原终端")
	}
	return f, nil
}

// Do not log argv or raw output. Compose, mysql and systemd may include
// deployment secrets even on failure. No credentials are passed on argv.
func execute(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdin = in
	cmd.Stdout = out
	cmd.Stderr = io.Discard
	cmd.WaitDelay = 3 * time.Second
	if e := cmd.Run(); e != nil {
		return fmt.Errorf("%s 执行结果待核实 (%w)", name, e)
	}
	return nil
}
func command(in []byte, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var b bytes.Buffer
	e := execute(ctx, bytes.NewReader(in), &b, name, args...)
	if e != nil {
		return "", e
	}
	return strings.TrimSpace(b.String()), nil
}
func run(name string, args ...string) (string, error) { return command(nil, name, args...) }
func mustRun(name string, args ...string) error {
	_, e := run(name, args...)
	return e
}
func hostID(root string) (string, error) {
	b, e := data("/etc/machine-id")
	if e != nil || len(strings.TrimSpace(string(b))) < 16 {
		return "", errors.New("本机缺少可核实的 machine-id")
	}
	return handoff.Hash([]string{strings.TrimSpace(string(b)), root}), nil
}
