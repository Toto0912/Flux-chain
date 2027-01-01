package httpapi

import "testing"

func TestPartialEditValues(t *testing.T) {
	for _, tc := range []struct {
		label                 string
		before, current, next any
		change, conflict      bool
	}{
		{"clear", "host", "host", "", true, false},
		{"remove limit", float64(3), int64(3), nil, true, false},
		{"explicit zero", int64(3), float64(3), 0, true, false},
		{"disable", true, true, false, true, false},
		{"reverted", 1, 2, 1, false, false},
		{"lost response", 1, 2, 2, false, false},
		{"conflict", 1, 2, 3, false, true},
		{"ordered hops", []int{1, 2}, []any{1.0, 2.0}, []int{2, 1}, true, false},
	} {
		t.Run(tc.label, func(t *testing.T) {
			changed, err := editChanged("字段", tc.before, tc.current, tc.next)
			if changed != tc.change || (err != nil) != tc.conflict {
				t.Fatal(changed, err)
			}
		})
	}
}

func TestPartialEditProjection(t *testing.T) {
	current := Row{"name": "old", "enabled": true, "amount": 20, "limit": 7}
	labels := map[string]string{"name": "名称", "enabled": "开关", "amount": "数量", "limit": "限速"}
	e := partialEdit{original: Row{"name": "old", "amount": 30, "limit": 7}, changes: Row{"name": "new", "amount": 30, "limit": nil}}
	next, d, err := e.merge(current, labels)
	if err != nil || len(d) != 2 || !d.Has("limit") || d["limit"] != nil || !next.Bool("enabled") || next.I("amount") != 20 || current.S("name") != "old" {
		t.Fatal(next, d, err)
	}
	_, again, err := e.merge(next, labels)
	if err != nil || len(again) != 0 {
		t.Fatal(again, err)
	}
	e.changes["amount"] = 40
	if _, d, err = e.merge(current, labels); err == nil || d != nil || Failure(err).Code != 409 {
		t.Fatal("applied a conflicting edit", err)
	}
	for _, key := range []string{"balance", "status"} {
		_, _, err := (partialEdit{original: Row{"name": "old"}, changes: Row{key: 1}}).merge(current, labels)
		if err == nil {
			t.Fatal("uneditable field", key)
		}
	}
}
