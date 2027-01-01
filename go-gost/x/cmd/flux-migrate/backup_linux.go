//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"syscall"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
)

// The index records absent optional files too. It contains no plaintext
// credentials. The original files themselves stay in the protected directory.
type backupIndex struct {
	Site                  h.Site
	Role                  int64
	Stage, Host, Instance string
	Created               int64
	Files                 []backupFile
}
type backupFile struct {
	Name, State, SHA256 string
	Size                int64
}

func capacity(dir string, need int64) error {
	var v syscall.Statfs_t
	if e := syscall.Statfs(dir, &v); e != nil {
		return e
	}
	if need < 0 || int64(v.Bavail)*v.Bsize < need {
		return fmt.Errorf("%s 空间不足，至少还需容纳 %d 字节", dir, need)
	}
	return nil
}
func (s *session) checkBackup(stage, instance, ref string) (backupIndex, error) {
	var b backupIndex
	dir := filepath.Join(s.dir, stage)
	path := filepath.Join(dir, "index.json")
	if e := expect(path, ref); e != nil {
		return b, e
	}
	if e := readJSON(path, &b); e != nil {
		return b, e
	}
	if b.Site != s.Site || s.Host != b.Host || b.Role != s.Role || b.Instance != instance || b.Stage != stage || len(b.Files) == 0 {
		return b, h.ErrMismatch
	}
	seen := map[string]bool{}
	var issues []error
	for _, v := range b.Files {
		if !safeName(v.Name) || seen[v.Name] {
			return b, h.ErrMismatch
		}
		seen[v.Name] = true
		path := filepath.Join(dir, v.Name)
		if v.State == "missing-optional" || v.State == "not-created" {
			if _, e := os.Lstat(path); !os.IsNotExist(e) {
				issues = append(issues, fmt.Errorf("清单以外的文件 %s", v.Name))
			}
			continue
		}
		if e := expect(path, v.SHA256); e != nil {
			issues = append(issues, e)
		}
	}
	return b, errors.Join(issues...)
}
func safeName(v string) bool { return v != "" && v != "." && v != ".." && filepath.Base(v) == v }
func (s *session) backup(stage, instance string, files map[string]string, optional, notCreated []string) (string, error) {
	dir := filepath.Join(s.dir, stage)
	if e := privateDir(dir); e != nil {
		return "", e
	}
	b := backupIndex{Site: s.Site, Host: s.Host, Role: s.Role, Instance: instance, Created: now(), Stage: stage}
	skip := map[string]bool{}
	for _, v := range optional {
		skip[v] = true
	}
	var names []string
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		path := files[name]
		item := backupFile{Name: name, State: "saved"}
		if !safeName(name) || name == "index.json" {
			return "", h.ErrMismatch
		}
		fi, e := os.Lstat(path)
		if os.IsNotExist(e) && skip[name] {
			item.State = "missing-optional"
		} else {
			if e != nil || !fi.Mode().IsRegular() {
				return "", fmt.Errorf("缺少原件或不是普通文件 %s", name)
			}
			item.SHA256, e = digest(path)
			if e != nil {
				return "", e
			}
			item.Size = fi.Size()
			target := filepath.Join(dir, name)
			if path != target {
				if e = copyChecked(path, target, item.SHA256, 0600); e != nil {
					return "", e
				}
			}
		}
		b.Files = append(b.Files, item)
	}
	for _, name := range notCreated {
		b.Files = append(b.Files, backupFile{Name: name, State: "not-created"})
	}
	p := filepath.Join(dir, "index.json")
	if e := saveJSON(p, b); e != nil {
		return "", e
	}
	d, e := digest(p)
	if e != nil {
		return "", e
	}
	_, e = s.checkBackup(stage, instance, d)
	return d, e
}
