// Package cutover tracks the one-time transition from a stopped v1.9.9
// deployment. No connection is shared with an old online writer.
package cutover

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/Toto0912/Flux-chain/shared/handoff"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

const (
	Survey = "survey" // P7
	Armed  = "armed"  // P8, no automatic reversal from here
	Taking = "taking" // P9 and isolated P10
	Active = "active"
	Marker = store.InstallationMarker
)

var ErrScope = errors.New("接管批次、数据库或密钥不匹配，请核对持久卷和备份")
var ErrAbsent = errors.New("缺少接管检查点，新库请先执行 setup，现库必须先完成迁移核验")

type Node struct {
	Instance string `json:"instance,omitempty"`
	Evidence string `json:"evidence"`
	Admitted bool   `json:"admitted,omitempty"`
}
type Group struct {
	Configuration string  `json:"configuration,omitempty"`
	Policy        int64   `json:"policy,omitempty"`
	Publication   string  `json:"publication,omitempty"`
	Kind          string  `json:"kind"`
	ID            int64   `json:"id"`
	Name          string  `json:"name"`
	Nodes         []int64 `json:"nodes"`
	Engine        string  `json:"engine"`
	Enabled       bool    `json:"enabled"`
	Revision      int64   `json:"revision"`
	Step          string  `json:"step"`
	Issue         string  `json:"issue,omitempty"`
	Sessions      string  `json:"sessions,omitempty"`
	Updated       int64   `json:"updated"`
}
type Record struct {
	Held                                                       Drift                    `json:"held,omitempty"`
	Rechecks                                                   []Reapproval             `json:"rechecks,omitempty"`
	Origin                                                     *handoff.Frozen          `json:"origin,omitempty"`
	Onsite                                                     map[int64]handoff.Result `json:"onsite,omitempty"`
	ReceiptHash                                                string                   `json:"receiptHash,omitempty"`
	Decision                                                   *Completion              `json:"completion,omitempty"`
	Decided                                                    int64                    `json:"decided,omitempty"`
	Narrow                                                     map[string]Narrowed      `json:"narrowed,omitempty"`
	Format                                                     int
	Database, Server, Plan, Batch, Backup, Phase, Installation string
	Started, Updated, Authorized, Completed                    int64
	Evidence                                                   []Approval
	Nodes                                                      map[int64]Node
	Groups                                                     map[string]Group
}
type Approval struct {
	At                                      int64
	Review, Isolation, Gost, Retired, Flows string
}
type seal struct {
	Record    Record
	Signature string
}
type Control struct {
	mu           sync.RWMutex
	state        Record
	path, secret string
	Writer       *store.Writer
}

func stamp(secret string, r Record) string {
	body, _ := json.Marshal(r)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("flux-chain/panel/cutover/2\x00"))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}
func open(cfg settings.Config) (*Control, error) {
	x := &Control{path: filepath.Join(cfg.StateDir, "activation.json"), secret: cfg.Secret}
	b, e := os.ReadFile(x.path)
	if os.IsNotExist(e) {
		return x, ErrAbsent
	}
	if e != nil {
		return nil, e
	}
	var s seal
	if wire.Decode(b, &s) != nil || !hmac.Equal([]byte(stamp(x.secret, s.Record)), []byte(s.Signature)) || s.Record.Format != 2 || s.Record.Database != cfg.Name || s.Record.Installation == "" {
		return nil, ErrScope
	}
	x.state = s.Record
	return x, nil
}
func (c *Control) persist(r Record) error {
	r.Updated = time.Now().UnixMilli()
	if err := store.Checkpoint(c.path, seal{r, stamp(c.secret, r)}); err != nil {
		return err
	}
	c.state = r
	return nil
}
func (c *Control) Snapshot() Record {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return clone(c.state)
}
func clone(r Record) Record {
	var out Record
	b, _ := json.Marshal(r)
	_ = json.Unmarshal(b, &out)
	return out
}
func (c *Control) Phase() string {
	if c == nil {
		return Active
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state.Phase
}
func (c *Control) Held(owner string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state.Phase == Taking && c.state.Suspended(owner)
}

// OriginalDeployment identifies a completed pre-handoff deployment for
// display. It is not a permit or evidence of the current runtime.
func (c *Control) OriginalDeployment(key, engine string, revision, started int64) bool {
	if c == nil {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	r := &c.state
	if r.Phase != Active || r.Decision == nil || started <= 0 || started > r.Completed {
		return false
	}
	original, ok := r.Decision.Approved[key]
	return ok && original.Revision == revision && original.Engine == engine
}

// ReviewBatch returns the current transfer and whether this node still
// needs operator approval. Pinned nodes must retry their actual admission.
func (c *Control) ReviewBatch(id int64) (string, bool) {
	if c == nil {
		return "", false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.state.Phase == Active {
		return "", false
	}
	_, pinned := c.state.Nodes[id]
	return c.state.Batch, c.state.Phase == Survey || c.state.Phase == Taking && !pinned
}
func (c *Control) Pin(id int64) (Node, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	n, ok := c.state.Nodes[id]
	return n, ok
}
func (c *Control) Update(ctx context.Context, change func(*Record) error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.Writer.Check(ctx); e != nil {
		return e
	}
	r := clone(c.state)
	if e := change(&r); e != nil {
		return e
	}
	if c.state.Decision != nil && (r.Decision == nil || r.Decision.ID() != c.state.Decision.ID() || r.Decided != c.state.Decided) {
		return ErrScope
	}
	if n := len(c.state.Rechecks); n > 0 && (len(r.Rechecks) < n || Fingerprint(r.Rechecks[:n]) != Fingerprint(c.state.Rechecks)) {
		return ErrScope
	}
	if r.Database != c.state.Database || r.Server != c.state.Server || r.Batch != c.state.Batch || r.Plan != c.state.Plan || r.Installation != c.state.Installation {
		return ErrScope
	}
	return c.persist(r)
}

func Seed(cfg settings.Config, p store.Plan, a store.Acceptance, frozen *handoff.Frozen) error {
	fresh := frozen == nil
	if !fresh && (a.DeploymentProof == "" || a.DeploymentProof != handoff.Hash(frozen)) {
		return handoff.ErrMismatch
	}
	c, e := open(cfg)
	if e == nil {
		r := c.state
		if (fresh || handoff.Hash(r.Origin) == a.DeploymentProof) && r.Server == p.Server && r.Batch == a.Batch && r.Plan == p.Digest && r.Backup == a.Backup && (r.Phase == Survey && !fresh || r.Phase == Armed && fresh) {
			return nil
		}
		return ErrScope
	}
	if !errors.Is(e, ErrAbsent) {
		return e
	}
	if (fresh && p.Source != "fresh") || (!fresh && (p.Source != "1.9.9" || a.Source != "1.9.9")) || p.Database != cfg.Name || p.Server == "" || p.MissingExit || len(p.Blocked) > 0 || p.Digest == "" || a.Digest != p.Digest || !wire.ValidBatch(a.Batch) {
		return ErrScope
	}
	r := Record{Origin: frozen, Format: 2, Database: p.Database, Server: p.Server, Plan: p.Digest, Batch: a.Batch, Backup: a.Backup, Started: time.Now().UnixMilli(), Installation: wire.ID(), Phase: Survey, Nodes: map[int64]Node{}, Groups: map[string]Group{}}
	if fresh {
		if a.Batch != "new" || a.Backup != "" || p.Tables["user"].Count != 1 {
			return ErrScope
		}
		for table, s := range p.Tables {
			if table != "user" && table != "vite_config" && s.Count != 0 {
				return errors.New("检测到存量数据，请按现库迁移流程接管，禁止执行初始化")
			}
		}
		r.Phase = Armed
	}
	return c.persist(r)
}

func Verify(ctx context.Context, db *store.DB, cfg settings.Config, digest string) (store.Plan, error) {
	conn, e := db.Conn(ctx)
	if e != nil {
		return store.Plan{}, e
	}
	defer conn.Close()
	return store.Verify(ctx, conn, cfg.Secret, digest)
}
func Start(ctx context.Context, db *store.DB, w *store.Writer, cfg settings.Config, setup bool) (*Control, error) {
	c, e := open(cfg)
	if setup && errors.Is(e, ErrAbsent) {
		if expected := os.Getenv("PANEL_BATCH"); expected != "" && expected != "new" {
			return nil, ErrScope
		}
		if n, x := store.Scalar(ctx, db, "SELECT COUNT(*) FROM vite_config WHERE name=?", Marker); x != nil || n != 0 {
			return nil, ErrScope
		}
		conn, x := db.Conn(ctx)
		if x != nil {
			return nil, x
		}
		p, x := store.Inspect(ctx, conn, cfg.Secret)
		conn.Close()
		if x != nil {
			return nil, x
		}
		if x = w.Check(ctx); x != nil {
			return nil, x
		}
		if x = Seed(cfg, p, store.Acceptance{Digest: p.Digest, Batch: "new"}, nil); x != nil {
			return nil, x
		}
		c, e = open(cfg)
	}
	if e != nil {
		return nil, e
	}
	r := c.state
	if r.Database != w.DB || r.Server != w.Server || setup && r.Backup != "" {
		return nil, ErrScope
	}
	if expected := os.Getenv("PANEL_BATCH"); expected != "" && expected != r.Batch {
		return nil, ErrScope
	}
	c.Writer = w
	if e = r.verifyActivation(ctx, db); e != nil {
		return nil, e
	}
	switch r.Phase {
	case Survey:
		if _, e = Verify(ctx, db, cfg, r.Plan); e != nil {
			return nil, e
		}
	case Armed, Taking, Active:
		if e = c.Enter(ctx, db, cfg); e != nil {
			return nil, e
		}
	default:
		return nil, ErrScope
	}
	return c, nil
}

// The marker is the first write to business storage. Only the exact P8
// checkpoint may retry that write, and only against the frozen snapshot.
func (c *Control) Enter(ctx context.Context, db *store.DB, cfg settings.Config) error {
	r := c.Snapshot()
	rows, err := store.Rows(ctx, db, "SELECT value FROM vite_config WHERE name=?", Marker)
	if err != nil {
		return err
	}
	if len(rows) == 0 && r.Phase == Armed {
		if _, err = Verify(ctx, db, cfg, r.Plan); err != nil {
			return err
		}
		if err = c.Writer.Check(ctx); err != nil {
			return err
		}
		if err = db.Tx(ctx, func(tx *sql.Tx) error {
			if _, e := store.Insert(ctx, tx, "vite_config", store.Row{"name": Marker, "value": r.Installation, "time": time.Now().UnixMilli()}); e != nil {
				return e
			}
			return store.InitializeAllocator(ctx, tx, r.Installation)
		}); err != nil {
			return err
		}
	} else if len(rows) != 1 || rows[0].S("value") != r.Installation {
		return ErrScope
	}
	if err = store.CheckAllocator(ctx, db, r.Installation); err != nil {
		return err
	}
	if r.Phase == Active {
		marker := filepath.Join(cfg.StateDir, "backup.id")
		if _, e := os.Lstat(marker); e == nil {
			if err = store.ArmRestore(ctx, db, r.Installation); err != nil {
				return err
			}
			if err = os.Remove(marker); err != nil {
				return err
			}
		} else if !os.IsNotExist(e) {
			return e
		}
	}
	if r.Phase != Armed {
		return nil
	}
	return c.Update(ctx, func(v *Record) error {
		if v.Phase != Armed {
			return ErrScope
		}
		v.Phase = Taking
		if r.Backup == "" {
			v.Phase = Active
			v.Completed = time.Now().UnixMilli()
		}
		return nil
	})
}

func BeforeApply(cfg settings.Config, a store.Acceptance) error {
	c, e := open(cfg)
	if errors.Is(e, ErrAbsent) {
		return nil
	}
	if e != nil {
		return e
	}
	r := c.state
	if r.Phase != Survey || a.Backup != r.Backup || a.Batch != r.Batch || a.Digest != r.Plan {
		return ErrScope
	}
	return nil
}
