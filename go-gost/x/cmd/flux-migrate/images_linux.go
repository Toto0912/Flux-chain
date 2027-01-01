//go:build linux

package main

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	h "github.com/Toto0912/Flux-chain/shared/handoff"
)

const repo = "ghcr.io/toto0912/flux-chain-"
const dbContainer = "gost-mysql"
const backContainer = "springboot-backend"
const frontContainer = "vite-frontend"
const netName = "gost-network"
const stateVolume = "fluxchain_panel_state"
const dbVolume = "mysql_data"
const imagesFile = "panel-images.tar.gz"

// Containerd and the classic Docker engine do not always expose the same
// type of image ID. Inspect what the tag actually exports and compare the
// configuration blob of the running architecture, never a tag to a digest.
func imageConfig(r io.Reader, tag string) (string, error) {
	t := tar.NewReader(r)
	var manifest []struct {
		Config   string
		RepoTags []string
	}
	blobs := map[string]string{}
	for {
		ent, e := t.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			return "", e
		}
		if !ent.FileInfo().Mode().IsRegular() || ent.Size > 8<<20 {
			continue
		}
		b, e := io.ReadAll(t)
		if e != nil {
			return "", e
		}
		path := strings.TrimPrefix(ent.Name, "./")
		if path == "manifest.json" {
			if manifest != nil || json.Unmarshal(b, &manifest) != nil {
				return "", h.ErrMismatch
			}
			continue
		}
		var c struct{ Architecture, OS string }
		if len(b) > 0 && b[0] == '{' && json.Unmarshal(b, &c) == nil && c.Architecture == "amd64" && c.OS == "linux" {
			blobs[path] = h.Sum(b)
		}
	}
	// Consume tar padding, or docker save may fail with a broken pipe.
	if _, e := io.Copy(io.Discard, r); e != nil {
		return "", e
	}
	result := ""
	for _, m := range manifest {
		for _, v := range m.RepoTags {
			if v == tag {
				d := blobs[strings.TrimPrefix(m.Config, "./")]
				if d == "" || result != "" && result != d {
					return "", h.ErrMismatch
				}
				result = d
			}
		}
	}
	if result == "" {
		return "", h.ErrMismatch
	}
	return result, nil
}

type imagePin struct{ Tag, ID, Config string }

func (p imagePin) current() error {
	live, e := run("docker", "image", "inspect", "--format", "{{.Id}} {{.Os}}/{{.Architecture}}", p.Tag)
	if e != nil || p.ID == "" || live != p.ID+" linux/amd64" {
		return fmt.Errorf("运行目录的镜像或架构已变化 %s", p.Tag)
	}
	return nil
}
func pinImage(tag, expected string) (imagePin, error) {
	id, e := run("docker", "image", "inspect", "-f", "{{.Id}}", tag)
	p := imagePin{tag, id, expected}
	if e != nil || p.current() != nil {
		return p, fmt.Errorf("未找到 linux/amd64 发行镜像 %s", tag)
	}
	if strings.TrimPrefix(id, "sha256:") == expected {
		return p, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	c := exec.CommandContext(ctx, "docker", "image", "save", tag)
	pipe, e := c.StdoutPipe()
	if e != nil {
		return p, e
	}
	if e = c.Start(); e != nil {
		return p, e
	}
	d, e := imageConfig(pipe, tag)
	if e != nil {
		cancel()
	}
	end := c.Wait()
	if e != nil || end != nil || d != expected || p.current() != nil {
		return p, fmt.Errorf("%s 与固定发行镜像不符，只有版本标签不能迁入", tag)
	}
	return p, nil
}
func releaseImages(pkg h.Release, from bool) (map[string]imagePin, error) {
	result := map[string]imagePin{}
	version, b, f := pkg.Version, pkg.Backend, pkg.Frontend
	if from {
		version, b, f = h.Source, h.OldBackend, h.OldFrontend
	}
	var issues []error
	for app, digest := range map[string]string{"backend": b, "frontend": f} {
		p, e := pinImage(repo+app+":"+version, digest)
		if e != nil {
			issues = append(issues, e)
		} else {
			result[app] = p
		}
	}
	return result, errors.Join(issues...)
}
func (s *session) stageImages(offline string) (map[string]imagePin, error) {
	if offline != "" {
		if e := expect(offline, s.Package.Files[imagesFile]); e != nil {
			return nil, errors.New("缺少同批离线镜像包或摘要不符")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()
		if e := execute(ctx, nil, io.Discard, "docker", "image", "load", "-i", filepath.Clean(offline)); e != nil {
			return nil, e
		}
	} else {
		for _, app := range []string{"backend", "frontend"} {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
			e := execute(ctx, nil, io.Discard, "docker", "pull", "--platform=linux/amd64", repo+app+":"+h.Version)
			cancel()
			if e != nil {
				return nil, errors.New("目标镜像下载失败，可改用同一发行包的离线材料继续")
			}
		}
	}
	imgs, e := releaseImages(s.Package, false)
	if e != nil {
		return nil, e
	}
	v, e := run("docker", "run", "--rm", "--network", "none", "--pull", "never", imgs["backend"].Tag, "version")
	if e != nil || v != "Flux-chain panel "+h.Version {
		return nil, errors.New("面板版本与迁入工具不符")
	}
	return imgs, nil
}
