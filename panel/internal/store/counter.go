package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strings"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
)

// One durable allocator per installation. This serializes only declaration
// of new decisions, never their execution or an ordinary renewal.
type Counter struct {
	Installation                string
	Last, Forward, Chain, Sites int64
	Restore                     RestoreFence
	previous                    string
}

func InstallationKey(id string) string { return wire.Fingerprint("installation", id) }
func (c Counter) seal() string         { return wire.Fingerprint("allocation", c) }
func (c *Counter) Next() (int64, error) {
	if c.Restore.Held() {
		return 0, ErrRestoring
	}
	if c.Last == math.MaxInt64 {
		return 0, errors.New("operation sequence exhausted")
	}
	c.Last++
	return c.Last, nil
}
func (c Counter) Save(ctx context.Context, tx *sql.Tx) error {
	var state any
	if c.Restore.Held() {
		b, e := json.Marshal(c.Restore)
		if e != nil {
			return e
		}
		state = string(b)
	}
	return RequireOne(ctx, tx, `UPDATE authority_counter SET restore_pending=?, last_op_seq=?,forward_high=?,chain_high=?,sites=?,seal=? WHERE installation_key=? AND seal=?`, state, c.Last, c.Forward, c.Chain, c.Sites, c.seal(), InstallationKey(c.Installation), c.previous)
}

func Allocation(ctx context.Context, q Queryer, lock bool) (Counter, error) {
	c, e := readCounter(ctx, q, lock)
	if e == nil && lock && c.Restore.Held() {
		return Counter{}, ErrRestoring
	}
	return c, e
}
func readCounter(ctx context.Context, q Queryer, lock bool) (Counter, error) {
	query := "SELECT * FROM authority_counter"
	if lock {
		query += " FOR UPDATE"
	}
	rows, err := Rows(ctx, q, query)
	if err != nil {
		return Counter{}, err
	}
	if len(rows) != 1 {
		return Counter{}, wire.ErrReconcile
	}
	r := rows[0]
	c := Counter{r.S("installation"), r.I("last_op_seq"), r.I("forward_high"), r.I("chain_high"), r.I("sites"), RestoreFence{}, r.S("seal")}
	if p := r.S("restore_pending"); p != "" {
		if wire.Strict([]byte(p), &c.Restore) != nil || !c.Restore.Held() {
			return Counter{}, wire.ErrReconcile
		}
	}
	if c.Installation == "" || c.Last < 0 || c.Forward < 0 || c.Chain < 0 || c.Sites < 0 || c.previous != c.seal() || r.S("installation_key") != InstallationKey(c.Installation) {
		return Counter{}, wire.ErrReconcile
	}
	return c, nil
}

// This scan is for installation/restore only. In particular, a rule removed
// from the business table may still be owned by a detached cleanup job.
func businessHigh(ctx context.Context, q Queryer, kind string) (int64, error) {
	field := "(SELECT MAX(id) FROM forward),(SELECT MAX(forward_id) FROM forward_operation),(SELECT MAX(forward_id) FROM tunnel_sync)"
	if kind == "chain" {
		field = "(SELECT MAX(id) FROM forward_chain),(SELECT MAX(chain_id) FROM chain_cleanup)"
	}
	var query = "SELECT GREATEST(0"
	for _, t := range []string{"rule_intent", "meter_stream", "resource_authority", "engine_owner_floor", "engine_operation", "engine_resource", "engine_usage_binding", "node_port_reservation", "engine_switch", "authority_operation"} {
		query += ",COALESCE((SELECT MAX(owner_id) FROM " + t + " WHERE owner_kind='" + kind + "'),0)"
	}
	for _, part := range strings.Split(field, ",") {
		query += ",COALESCE(" + part + ",0)"
	}
	return Scalar(ctx, q, query+",COALESCE((SELECT MAX(result_id) FROM operation_request WHERE kind=?),0))", kind+"-create")
}

// Only the verified transition which writes the installation marker calls
// this function. A missing counter on an existing installation is an error.
func InitializeAllocator(ctx context.Context, tx *sql.Tx, installation string) error {
	if installation == "" {
		return wire.ErrInvalid
	}
	n, e := Scalar(ctx, tx, "SELECT (SELECT COUNT(*) FROM authority_counter)+(SELECT COUNT(*) FROM authority_operation)+(SELECT COUNT(*) FROM authority_member)+(SELECT COUNT(*) FROM authority_reclaim)+(SELECT COUNT(*) FROM resource_step)")
	if e != nil {
		return e
	}
	if n != 0 {
		return wire.ErrReconcile
	}
	c := Counter{Installation: installation}
	if c.Forward, e = businessHigh(ctx, tx, "forward"); e != nil {
		return e
	}
	if c.Chain, e = businessHigh(ctx, tx, "chain"); e != nil {
		return e
	}
	_, e = tx.ExecContext(ctx, "INSERT INTO authority_counter(installation_key,installation,last_op_seq,forward_high,chain_high,sites,seal) VALUES(?,?,0,?,?,0,?)", InstallationKey(installation), installation, c.Forward, c.Chain, c.seal())
	return e
}
func CheckAllocator(ctx context.Context, q Queryer, id string) error {
	c, e := Allocation(ctx, q, false)
	if e != nil {
		return e
	}
	if c.Installation != id {
		return wire.ErrReconcile
	}
	n, e := Scalar(ctx, q, `SELECT COUNT(*) FROM authority_reclaim WHERE installation_key=?`, InstallationKey(id))
	if e != nil {
		return e
	}
	if n != c.Sites {
		return wire.ErrReconcile
	}
	seq, e := Scalar(ctx, q, `SELECT GREATEST(COALESCE((SELECT MAX(op_seq) FROM authority_operation),0),COALESCE((SELECT MAX(op_seq) FROM authority_member),0),COALESCE((SELECT MAX(closed_through) FROM authority_reclaim),0))`)
	if e != nil {
		return e
	}
	if seq > c.Last {
		return wire.ErrReconcile
	}
	for k, v := range map[string]int64{"forward": c.Forward, "chain": c.Chain} {
		h, e := businessHigh(ctx, q, k)
		if e != nil {
			return e
		}
		if h > v {
			return wire.ErrReconcile
		}
	}
	return nil
}
