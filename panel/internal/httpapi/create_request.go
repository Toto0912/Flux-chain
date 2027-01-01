package httpapi

import (
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"

	"github.com/Toto0912/Flux-chain/panel/internal/control"
	"github.com/Toto0912/Flux-chain/panel/internal/engine"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-sql-driver/mysql"
)

type createRequest struct {
	kind, request, digest string
	replay                *Result
}
type createResult struct {
	RetriedAs string           `json:"retriedAs,omitempty"`
	Next      string           `json:"nextRequest,omitempty"`
	Refusal   *listenRejection `json:"refusal,omitempty"`
	Op        string           `json:"op"`
	Sequence  int64            `json:"opSeq"`
	Port      int64            `json:"port"`
	Grant     int64            `json:"grant,omitempty"`
	Tunnel    int64            `json:"tunnel,omitempty"`
	Revision  int64            `json:"revision"`
	Kernel    bool             `json:"kernel,omitempty"`
}

// A listener refusal is final only after the candidate, operation and port
// have been removed together. A missing rule alone is never proof of failure.
type cleanedCreate struct{ refusal *listenRejection }

func (e *cleanedCreate) Error() string { return "forward create rejected and cleaned" }

var createID = regexp.MustCompile("^[0-9a-f]{32}$")

func (c *Call) startCreate(kind string) *Result {
	id, _ := c.Body["requestId"].(string)
	if !createID.MatchString(id) {
		r := Fail("请更新页面或调用方并提供有效的 requestId")
		return &r
	}
	c.creation = &createRequest{kind: kind + "-create", request: id}
	if !c.Body.Bool("requestStatus") {
		return nil
	}
	// A restored tab has no raw config. A status check never inserts a row.
	var result Result
	e := c.DB.Tx(c.Ctx, func(tx *sql.Tx) error {
		r, err := c.creation.lookup(c, tx)
		if errors.Is(err, sql.ErrNoRows) {
			result = Reply(404, "未查到已受理的请求，请核实列表或按原内容重试", nil)
			return nil
		}
		if err != nil {
			return err
		}
		result, err = c.creation.status(c, tx, r)
		return err
	})
	if e != nil {
		result = Failure(e)
	}
	return &result
}
func (c *Call) identifyCreate(input Row) {
	if c.creation != nil {
		b := input.Copy()
		if b.I("in_port") == 0 {
			b["in_port"] = "auto"
		}
		c.creation.digest = wire.Fingerprint(c.creation.kind, b)
	}
}
func (r *createRequest) lookup(c *Call, tx *sql.Tx) (Row, error) {
	return store.One(c.Ctx, tx, `SELECT request_id,digest,result_id,stage,detail FROM operation_request WHERE actor_id=? AND kind=? AND request_id=? FOR UPDATE`, c.Actor.ID, r.kind, r.request)
}

// This is the very first statement of *each* creation transaction, including
// the second pass after a DNS preview. On rollback the reservation disappears.
func (c *Call) claimCreate(tx *sql.Tx) (bool, error) {
	r := c.creation
	if r == nil {
		return false, nil
	}
	if !wire.IsDigest(r.digest) {
		return false, wire.ErrInvalid
	}
	_, e := tx.ExecContext(c.Ctx, `INSERT INTO operation_request(actor_id,kind,request_id,digest,result_id,created_at) VALUES(?,?,?,?,0,?) ON DUPLICATE KEY UPDATE request_id=request_id`, c.Actor.ID, r.kind, r.request, r.digest, millis())
	if e != nil {
		var m *mysql.MySQLError
		if errors.As(e, &m) && (m.Number == 1205 || m.Number == 1213) {
			v := Reply(409, "请求尚待核实，请用原请求号重试", Row{"retryOriginal": true})
			r.replay = &v
		}
		return false, e
	}
	orig, e := r.lookup(c, tx)
	if e != nil {
		return false, e
	}
	if orig.S("digest") != r.digest {
		v := Reply(409, "同一请求的内容已变化，请核对首次保存", nil)
		r.replay = &v
		return true, nil
	}
	if orig.I("result_id") == 0 {
		return false, nil
	}
	result, e := r.status(c, tx, orig)
	if e != nil {
		return false, e
	}
	r.replay = &result
	return true, nil
}

func (c *Call) finishCreate(tx *sql.Tx, t Row, op string, rev, grant int64, kernel bool) error {
	req := c.creation
	if req == nil {
		return nil
	}
	info := createResult{Op: op, Port: t.I("in_port"), Grant: grant, Tunnel: t.I("tunnel_id"), Revision: rev, Kernel: kernel}
	if c.managed {
		ref, e := control.Lookup(c.Ctx, tx, op)
		if e != nil {
			return e
		}
		info.Sequence = ref.OpSeq
	}
	if t.I("id") <= 0 || info.Port <= 0 || t.I("user_id") != c.Actor.ID {
		return wire.ErrConflict
	}
	detail, e := json.Marshal(info)
	if e != nil {
		return e
	}
	return store.RequireOne(c.Ctx, tx, `UPDATE operation_request SET result_id=?,detail=?,stage='accepted',updated_at=? WHERE actor_id=? AND kind=? AND request_id=? AND digest=? AND result_id=0`, t.I("id"), detail, millis(), c.Actor.ID, req.kind, req.request, req.digest)
}

func (r *createRequest) resolve(c *Call, tx *sql.Tx, row Row) (Row, createResult, error) {
	// Only follow a committed, bounded chain of replacements. Always answer
	// with the external ID and never create a new attempt from a lookup.
	var saved createResult
	var first createResult
	for attempt := 1; ; attempt++ {
		saved = createResult{}
		if row.I("result_id") <= 0 || wire.Strict([]byte(row.S("detail")), &saved) != nil || saved.Port <= 0 || c.managed && saved.Sequence <= 0 {
			return nil, createResult{}, wire.ErrReconcile
		}
		if attempt == 1 {
			first = saved
		} else if first.Grant != saved.Grant || first.Tunnel != saved.Tunnel || saved.Kernel {
			return nil, createResult{}, wire.ErrReconcile
		}
		if saved.Next == "" {
			break
		}
		if attempt >= maxCreateAttempts || r.kind != "forward-create" || saved.Kernel || row.S("stage") != "listen-rejected" ||
			!createID.MatchString(saved.Next) || saved.Refusal == nil || !saved.Refusal.Failure.Valid() || saved.Refusal.Failure.Code != wire.AddressInUse {
			return nil, createResult{}, wire.ErrReconcile
		}
		next := createRequest{kind: r.kind, request: saved.Next}
		child, err := next.lookup(c, tx)
		if err != nil || child.S("digest") != row.S("digest") {
			return nil, createResult{}, wire.ErrReconcile
		}
		row = child
	}
	return row, saved, nil
}

func (saved createResult) visible(c *Call, tx *sql.Tx) (bool, error) {
	if c.Admin() || saved.Tunnel <= 0 {
		return true, nil
	}
	n, err := store.Scalar(c.Ctx, tx, `SELECT COUNT(*) FROM user_tunnel WHERE id=? AND user_id=? AND tunnel_id=? AND status=1 AND exp_time>?`, saved.Grant, c.Actor.ID, saved.Tunnel, millis())
	return n == 1, err
}

func (r *createRequest) status(c *Call, tx *sql.Tx, row Row) (Result, error) {
	row, saved, err := r.resolve(c, tx, row)
	if err != nil {
		return Result{}, err
	}
	id := row.I("result_id")
	table := "forward"
	if r.kind == "chain-create" {
		table = "forward_chain"
	}
	gone := Reply(410, "原请求已处理，规则已删除或不再可见", nil)
	visible, err := saved.visible(c, tx)
	if err != nil {
		return Result{}, err
	}
	if !visible {
		return gone, nil
	}
	current, e := store.One(c.Ctx, tx, "SELECT * FROM "+store.Ident(table)+" WHERE id=? AND user_id=? FOR UPDATE", id, c.Actor.ID)
	if errors.Is(e, sql.ErrNoRows) {
		if r.kind == "forward-create" && !saved.Kernel && row.S("stage") == "listen-rejected" {
			return c.rejectedCreate(r.request, saved.Refusal), nil
		}
		return gone, nil
	}
	if e != nil {
		return Result{}, e
	}
	out := Row{"id": id, "inPort": saved.Port, "requestId": r.request, "replayed": true}
	pending := func() Result { out["pending"] = true; return Reply(202, "已受理，等待节点确认", out) }
	failed := func() Result {
		out["phase"] = "FAILED"
		return Reply(-1, "原请求已受理，部署未成功，请在原规则中核实", out)
	}
	if saved.Kernel {
		ended := func() Result {
			out["phase"] = "ENDED"
			return Reply(-1, "原创建操作已结束，请在原规则中核实结果", out)
		}
		owner := "forward"
		if table == "forward_chain" {
			owner = "chain"
		}
		v, e := store.One(c.Ctx, tx, `SELECT phase,failure_category,op_id,owner_kind,owner_id,rev,policy_epoch,
 request_digest,IF(phase='DONE',new_plan,NULL) AS new_plan FROM engine_operation
 WHERE op_id=? AND owner_kind=? AND owner_id=? AND rev=? AND operation_kind='create'`, saved.Op, owner, id, saved.Revision)
		if errors.Is(e, sql.ErrNoRows) {
			return ended(), nil
		}
		if e != nil {
			return Result{}, e
		}
		switch v.S("phase") {
		case "FAILED", "REJECTED", "ROLLED_BACK", "CANCELLED":
			return failed(), nil
		case "CONFIRMED":
		case "DONE":
			// Retiring a confirmed deployment and cleaning up an aborted one
			// both finish as DONE. Neither operation can still be pending.
			if v.S("failure_category") != "" || current.I("confirmed_rev") <= saved.Revision {
				return ended(), nil
			}
			ok, err := confirmedHandoff(c, tx, v, current, saved.Sequence > 0)
			if err != nil {
				return Result{}, err
			}
			if !ok {
				return ended(), nil
			}
			out["currentStatus"] = current.I("status")
			out["currentEngine"] = current.S("effective_engine")
			return Reply(0, "原请求已处理，引擎已切换，请查看当前规则", out), nil
		case "PLANNED", "PREPARED", "DOWNSTREAM_READY", "ENTRY_COMMITTED", "APPLY_UNCONFIRMED", "BLOCKED":
			return pending(), nil
		default:
			return ended(), nil
		}
	}
	if current.I("status") == -1 {
		return failed(), nil
	}
	if saved.Revision > 0 && current.I("confirmed_rev") < saved.Revision || current.I("status") == -3 && current.I("confirmed_rev") == 0 {
		return pending(), nil
	}
	if table == "forward_chain" && current.S("pending_operation") == "create" {
		return pending(), nil
	}
	return Reply(0, "原请求已处理，请查看原规则", out), nil
}

// A later rule revision alone does not prove the outcome of a create.
// Check the recorded membership, its receipts, and the completed switch.
func confirmedHandoff(c *Call, tx *sql.Tx, operation, current Row, managed bool) (bool, error) {
	j, err := engine.ReadJob(operation)
	if err != nil || j.Mode != "create" {
		return false, nil
	}
	ok, err := exists(c.Ctx, tx, `SELECT 1 FROM engine_switch WHERE owner_kind=? AND owner_id=?
 AND finished_at IS NOT NULL AND phase='SUCCEEDED' AND target_engine=?
 AND revision>? AND revision<=?`, j.Owner.Kind, j.Owner.ID, current.S("effective_engine"), j.Rev, current.I("confirmed_rev"))
	if err != nil || !ok {
		return false, err
	}
	phase := "CONFIRMED"
	// Managed jobs issue prepare only. Their publication commits through the
	// authority protocol after the per-node preparations are acknowledged.
	if managed || j.Paused {
		phase = "PREPARED"
	}
	rows, err := store.Rows(c.Ctx, tx, `SELECT node_id FROM engine_operation_node
 WHERE op_id=? AND ack=1 AND phase=? AND error IS NULL`, j.Op, phase)
	if err != nil || len(rows) != len(j.Order) {
		return false, err
	}
	for _, row := range rows {
		if len(j.Items[row.I("node_id")]) == 0 {
			return false, nil
		}
	}
	return true, nil
}

func (c *Call) reusing() *Result {
	if c.creation == nil {
		return nil
	}
	return c.creation.replay
}
func (c *Call) stageRule(tx *sql.Tx, table string, t Row) (int64, error) {
	if c.managed {
		return store.StageRule(c.Ctx, tx, table, t, millis())
	}
	return store.InsertRule(c.Ctx, tx, table, t, millis())
}
