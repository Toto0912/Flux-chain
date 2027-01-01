package httpapi

import (
	"bytes"
	"encoding/json"
	"math"
)

type editConflict string

func (e editConflict) Error() string { return string(e) + "已变更，请刷新后重新编辑" }

// A partial edit contains only the values the editor touched. Handlers project
// editable fields explicitly. Read-only values and credentials never round-trip.
type partialEdit struct {
	original, changes Row
}

func readEdit(r Row, meta ...string) (partialEdit, error) {
	before, bok := r["original"].(map[string]any)
	after, aok := r["changes"].(map[string]any)
	if !aok || !bok {
		return partialEdit{}, editConflict("编辑页面版本")
	}
	if len(before) != len(after) || (len(after) == 0 && r["redeploy"] != true) {
		return partialEdit{}, reject("无效的编辑内容")
	}
	allowed := map[string]bool{"original": true, "changes": true}
	for _, k := range meta {
		allowed[k] = true
	}
	for k := range r {
		if !allowed[k] {
			return partialEdit{}, reject("无效的编辑内容")
		}
	}
	if allowed["id"] && !validNumber(r, "id", 1, math.MaxInt64) {
		return partialEdit{}, reject("无效的编辑内容")
	}
	return partialEdit{original: before, changes: after}, nil
}

// Use the public JSON representation, so typed numbers and arrays from a
// stored projection compare correctly to a decoded request. Null is distinct
// from an empty string, zero and false.
func sameEditValue(a, b any) bool {
	x, err := json.Marshal(a)
	if err != nil {
		return false
	}
	y, err := json.Marshal(b)
	return err == nil && bytes.Equal(x, y)
}

// Check again on the locked row, before any write. The same target may have
// been committed already if the original response was lost.
func editChanged(label string, before, current, next any) (bool, error) {
	if sameEditValue(before, next) || sameEditValue(current, next) {
		return false, nil
	}
	if !sameEditValue(current, before) {
		return false, editConflict(label)
	}
	return true, nil
}

// current contains only public, editable values. Validate the merged
// configuration with the resource's own rules, then persist just delta.
func (e partialEdit) merge(current Row, labels map[string]string) (next, delta Row, err error) {
	next, delta = current.Copy(), Row{}
	for k, v := range e.changes {
		label, allowed := labels[k]
		if !allowed || !current.Has(k) || !e.original.Has(k) {
			return nil, nil, reject("无效的编辑字段或原值")
		}
		changed, err := editChanged(label, e.original[k], current[k], v)
		if err != nil {
			return nil, nil, err
		}
		if changed {
			next[k] = v
			delta[k] = v
		}
	}
	return next, delta, nil
}
