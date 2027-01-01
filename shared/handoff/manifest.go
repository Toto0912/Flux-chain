// Package handoff defines the small public records exchanged between the
// original hosts. It is intentionally independent of any running service.
package handoff

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// Source binaries come from the immutable upstream v1.9.9 release. Image
// values are SHA-256 of the linux/amd64 image CONFIG blob, not the manifest,
// image tag, or the content-store-specific .Id returned by docker inspect.
const (
	Version     = "2.0.0"
	Source      = "1.9.9"
	Schema      = "1.9.9-to-2.0.0"
	OldBackend  = "d17001af05be34dffd0cfb37885d5944a2024ae4fde97580398c447434550c2e"
	OldFrontend = "4533025bc104d9dd608c6bd75a8903c1562ec5a52e0892019b42a1324fc9fb47"
)

func OldNode(arch string) string {
	switch arch {
	case "amd64":
		return "b6a02ec79bc531847ac3ca698f54c974c5025046a88c55dfe4b123e1e223b3c7"
	case "arm64":
		return "6b02df8addfd2e282cfa5690b79eeaa99f9d2dee6fb2d0d539296022fc2e06e6"
	}
	return ""
}

func Hash(v any) string {
	b, e := json.Marshal(v)
	if e != nil {
		return ""
	}
	return Sum(b)
}
func Sum(b []byte) string { d := sha256.Sum256(b); return hex.EncodeToString(d[:]) }
func Digest(s string) bool {
	if len(s) != 64 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

type Release struct {
	From     string            `json:"from"`
	Version  string            `json:"version"`
	Schema   string            `json:"schema"`
	Backend  string            `json:"backend"`
	Frontend string            `json:"frontend"`
	Files    map[string]string `json:"files"`
}

func (r Release) Check() error {
	if r.From != Source || r.Version != Version || r.Schema != Schema || !Digest(r.Backend) || !Digest(r.Frontend) || r.Backend == OldBackend || r.Frontend == OldFrontend {
		return fmt.Errorf("仅支持官方 v1.9.9 迁入固定的 v2.0.0，核实两个版本的制品和架构")
	}
	for _, name := range []string{"VERSION", "install.sh", "panel_install.sh", "docker-compose-v4.yml", "docker-compose-v6.yml", "gost.sql", "2.0.0.sql", "schema-1.9.9.tsv", "schema.tsv", "migration-2.0.0.json", "gost-linux-amd64", "gost-linux-arm64", "flux-migrate-linux-amd64", "flux-migrate-linux-arm64"} {
		if !Digest(r.Files[name]) {
			return fmt.Errorf("缺少可信发行文件 %s", name)
		}
	}
	return nil
}
func (r Release) ImagePair() string { return Hash([2]string{r.Backend, r.Frontend}) }
func OldPair() string               { return Hash([2]string{OldBackend, OldFrontend}) }
