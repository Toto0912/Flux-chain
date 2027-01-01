package handoff

import (
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// Frozen is specific to one stopped deployment. The SQL backup stays on
// the panel machine and each original node folder stays on that machine.
type Frozen struct {
	Site
	Package   Release          `json:"package"`
	Database  string           `json:"database"`
	Server    string           `json:"server"`
	Plan      string           `json:"plan"`
	Backup    string           `json:"backup"`
	Isolation string           `json:"isolation"`
	Ready     map[int64]Result `json:"ready"`
	Stopped   map[int64]Result `json:"stopped"`
	Seal      string           `json:"seal"`
}

func (v Frozen) seal(key string) string { v.Seal = ""; return sign(key, "frozen", v) }
func (v *Frozen) SealWith(key string)   { v.Seal = v.seal(key) }
func (v Frozen) Check(keys map[int64]string) error {
	if !v.Site.Valid() || v.Package.Check() != nil || v.Release != Hash(v.Package) || keys[0] == "" || v.Seal != v.seal(keys[0]) || v.Database == "" || v.Server == "" || !Digest(v.Plan) || !Digest(v.Backup) || !wire.ValidBatch(v.Isolation) || len(v.Ready) != len(keys) || len(v.Stopped) != len(keys) {
		return ErrMismatch
	}
	for n, key := range keys {
		prev, x := v.Ready[n], v.Stopped[n]
		if prev.Request.Site != v.Site || prev.Request.Node != n || prev.Request.Step != Ready || prev.Request.Input != v.Deployment || prev.Request.Scope != v.Release || prev.Check(key, v.Package, prev.Request) != nil ||
			x.Request.Step != Freeze || x.Request.Scope != Hash(v.Isolation) || !x.Follows(prev) || x.Check(key, v.Package, x.Request) != nil {
			return fmt.Errorf("%w (%s)", ErrMismatch, Participant(n))
		}
	}
	return nil
}

func (v Frozen) Activation() string {
	return Hash([]string{v.Deployment, v.Server, v.Database, v.Batch, v.Plan, v.Backup, v.Seal})
}
