package httpapi

import (
	"database/sql"
	"math"

	"github.com/Toto0912/Flux-chain/panel/internal/auth"
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
)

// An edit identifies only the fields the operator changed, and their values
// when the dialog opened. Counters and balance revisions are never edit tokens.
type accountEdit struct {
	id, expectedUserID int64
	partialEdit
}

var editFields = map[string]struct {
	column, label string
	max           int64
}{
	"num":           {"num", "转发数量", math.MaxInt32},
	"flow":          {"flow", "流量额度", math.MaxInt64},
	"expTime":       {"exp_time", "到期时间", math.MaxInt64},
	"flowResetTime": {"flow_reset_time", "重置日", 31},
	"status":        {"status", "启停状态", 1},
	"user":          {"user", "用户名", 0},
	"speedId":       {"speed_id", "限速规则", math.MaxInt32},
}

func parseEdit(r Row, grant bool) (accountEdit, error) {
	edit := accountEdit{id: r.I("id"), partialEdit: partialEdit{original: Row{}, changes: Row{}}}
	meta := []string{"id"}
	if grant {
		owner, err := expectedGrantOwner(r)
		if err != nil {
			return edit, err
		}
		edit.expectedUserID = owner
		meta = append(meta, "expectedUserId")
	}
	raw, err := readEdit(r, meta...)
	if err != nil {
		return edit, err
	}
	before, after := raw.original, raw.changes
	for key, target := range after {
		if key == "pwd" && !grant {
			// The password is write-only. Use the account edit timestamp
			// for it alone, never an old password or a password hash.
			pwd, ok := target.(string)
			if !ok || !validNumber(before, "updatedTime", 0, math.MaxInt64) {
				return edit, reject("请检查密码并重新打开编辑页面")
			}
			if err := auth.ValidateNewPassword(pwd); err != nil {
				return edit, reject("%s", err)
			}
			edit.changes[key] = pwd
			edit.original["updatedTime"] = before.I("updatedTime")
			continue
		}
		spec, allowed := editFields[key]
		original, ok := before[key]
		if !allowed || !ok || (grant && key == "user") || (!grant && key == "speedId") {
			return edit, reject("无效的编辑字段或原值")
		}
		if key == "user" {
			_, wasString := original.(string)
			name, isString := target.(string)
			if !wasString || !isString {
				return edit, reject("请检查用户名")
			}
			if name != original {
				if err := auth.ValidateNewUsername(name); err != nil {
					return edit, reject("%s", err)
				}
			}
		} else {
			for _, part := range []Row{before, after} {
				min := int64(0)
				if key == "speedId" {
					if part[key] == nil {
						continue
					}
					min = 1
				}
				if !validNumber(part, key, min, spec.max) {
					return edit, reject("请检查%s", spec.label)
				}
				part[key] = part.I(key)
			}
		}
		// Even if an editor sends a field it reverted, leave the latest value alone.
		if !sameEditValue(before[key], after[key]) {
			edit.original[key] = before[key]
			edit.changes[key] = after[key]
		}
	}
	return edit, nil
}

// Called on the locked subject both before reserving an earlier calendar
// boundary and in the final transaction. A lost successful response can be
// retried without applying the same change or syncing its limiter again.
func (e accountEdit) delta(current Row) (Row, error) {
	if e.expectedUserID != 0 && current.I("user_id") != e.expectedUserID {
		return nil, grantConflict
	}
	delta := Row{}
	for key, target := range e.changes {
		if key == "pwd" {
			if auth.Matches(e.changes.S("pwd"), current.S("pwd")) {
				continue
			}
			if current.I("updated_time") != e.original.I("updatedTime") {
				return nil, editConflict("账号配置")
			}
			delta["pwd"] = target
			continue
		}
		field := editFields[key]
		changed, err := editChanged(field.label, e.original.S(key), current.S(field.column), e.changes.S(key))
		if err != nil {
			return nil, err
		}
		if changed {
			delta[field.column] = target
		}
	}
	return delta, nil
}

func (e accountEdit) check(current Row) error {
	_, err := e.delta(current)
	return err
}

func (c *Call) editAccount(kind string) Result {
	grant := kind == billing.Grant
	edit, err := parseEdit(c.Body, grant)
	if err != nil {
		return Failure(err)
	}
	var changed, speed bool
	result := c.calendarEdit(kind, edit, func(tx *sql.Tx, plan billing.BoundaryPlan) error {
		var l *billing.Ledger
		var subject Row
		var err error
		if grant {
			l, subject, err = grantLock(c.Ctx, tx, edit.id, edit.expectedUserID)
		} else {
			l, err = billing.Lock(c.Ctx, tx, edit.id)
			if err == nil {
				subject = l.Owner
				if subject.I("role_id") == 0 {
					return reject("不能修改管理员")
				}
			}
		}
		if err != nil {
			return err
		}
		delta, err := edit.delta(subject)
		if err != nil {
			return err
		}
		if delta.Has("flow_reset_time") {
			if err = plan.Check(l, subject, delta.I("flow_reset_time")); err != nil {
				return err
			}
		}
		changed = len(delta) > 0
		if !changed {
			return l.Settle(subject, nil)
		}
		speed = delta.Has("speed_id")
		if speed {
			if err = c.changeSpeed(tx, l, subject, delta, edit.changes); err != nil {
				return err
			}
		}
		if !grant {
			if delta.Has("pwd") {
				delta["pwd"] = auth.Hash(delta.S("pwd"))
			}
			delta["updated_time"] = max(millis(), subject.I("updated_time")+1)
		}
		old := subject.Copy()
		if err = saveLimits(l, subject, delta); err != nil {
			return err
		}
		if grant {
			return nil
		}
		if subject.S("user") != old.S("user") {
			if _, err = tx.ExecContext(c.Ctx, "UPDATE forward SET user_name=? WHERE user_id=?", subject.S("user"), edit.id); err != nil {
				return err
			}
		}
		if subject.I("status") == 1 && (old.I("status") != 1 || old.I("exp_time") != subject.I("exp_time")) {
			return l.Reconcile()
		}
		return nil
	})
	if result.Code != 0 {
		return result
	}
	if changed {
		c.leases.changed()
	}
	if speed {
		return c.syncSpeed(edit.id, edit.expectedUserID, nil)
	}
	if edit.changes.Has("speedId") {
		// Replay after a lost update response. Report outstanding references
		// without sending another RPC or incrementing the reference revision.
		return c.pendingSpeed(edit.id)
	}
	return result
}
