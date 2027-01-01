package store

import (
	"context"
	_ "embed"
	"fmt"
	"sort"
	"strings"
)

// The source layout is the complete official v1.9.9 business schema.
// Preserve projection order independently of any later target columns.
//
//go:embed schema-1.9.9.tsv
var legacyLayout string

//go:embed schema.tsv
var baseline string

type layout struct {
	columns          map[string]map[string]string
	indexes, primary map[string]string
	tables           []string
}

func parseLayout(data string) layout {
	v := layout{columns: map[string]map[string]string{}, indexes: map[string]string{}, primary: map[string]string{}}
	parts := strings.Split(strings.ReplaceAll(strings.TrimSpace(data), "\r\n", "\n"), "\n\n")
	for _, s := range strings.Split(parts[0], "\n") {
		a := strings.Split(s, "|")
		if v.columns[a[0]] == nil {
			v.tables = append(v.tables, a[0])
			v.columns[a[0]] = map[string]string{}
		}
		v.columns[a[0]][a[1]] = s
	}
	for _, s := range strings.Split(parts[1], "\n") {
		a := strings.Split(s, "|")
		v.indexes[a[0]+"."+a[1]] = a[2] + "|" + a[3]
		if a[1] == "PRIMARY" {
			v.primary[a[0]] = a[3]
		}
	}
	return v
}

var sourceShape = parseLayout(legacyLayout)
var targetShape = parseLayout(baseline)
var columns = targetShape.columns

type ddlStep struct{ query, table, index string }

func steps() []ddlStep {
	var out []ddlStep
	for _, q := range strings.Split(migrationSQL, ";") {
		q = strings.TrimSpace(q)
		if q == "" {
			continue
		}
		f := strings.Fields(q)
		s := ddlStep{query: q, table: f[2]}
		if f[1] == "INDEX" {
			s.table = strings.Split(f[4], "(")[0]
			s.index = f[2]
		}
		if columns[s.table] == nil {
			panic("unregistered schema change: " + s.table)
		}
		out = append(out, s)
	}
	return out
}
func prefix(n int) layout {
	if n == 0 {
		return sourceShape
	}
	v := parseLayout(legacyLayout)
	all := steps()
	for _, s := range all[:n] {
		if s.index != "" {
			continue
		}
		if v.columns[s.table] == nil {
			v.tables = append(v.tables, s.table)
		}
		v.columns[s.table] = columns[s.table]
		for k, val := range targetShape.indexes {
			if strings.HasPrefix(k, s.table+".") {
				v.indexes[k] = val
			}
		}
	}
	for _, s := range all[n:] {
		if s.index != "" {
			delete(v.indexes, s.table+"."+s.index)
		}
	}
	return v
}

// Older incremental installs omitted an entire unused Telegram block on
// these two tables. Never accept partial blocks or a mismatched index.
var legacyDefaults = map[string]string{
	"telegram_chat_id": "NULL", "telegram_bound_time": "NULL",
	"telegram_notify_enabled": "0", "telegram_notify_expire_days": "3", "telegram_notify_remain_flow_gb": "5",
}

func (s *Schema) legacyBlocks(observed, indexes map[string]string) {
	if s.Progress != 0 {
		return
	}
	for _, t := range []string{"node", "speed_limit"} {
		idx := t + ".uk_user_telegram_chat_id"
		missing := indexes[idx] == ""
		for field := range legacyDefaults {
			missing = missing && observed[t+"."+field] == ""
		}
		if !missing {
			continue
		}
		for field := range legacyDefaults {
			observed[t+"."+field] = sourceShape.columns[t][field]
		}
		indexes[idx] = sourceShape.indexes[idx]
		s.missingBlock[t] = true
		s.Notes = append(s.Notes, "迁入时补齐 "+t+" 历史通知字段和索引")
	}
}

type Schema struct {
	missingBlock    map[string]bool
	convert         []string
	widenStatistics bool
	Source          string   `json:"source"`
	Progress        int      `json:"schemaSteps"`
	MissingExit     bool     `json:"missingExit"`
	Blocked         []string `json:"blocked,omitempty"`
	Notes           []string `json:"notes,omitempty"`
}

func CheckSchema(ctx context.Context, q Queryer) (Schema, error) {
	var s Schema
	cols, err := Rows(ctx, q, `SELECT table_name AS tbl,column_name AS col,column_type AS typ,is_nullable AS nullable,
  COALESCE(column_default,'<NULL>') AS def,extra AS ext FROM information_schema.columns WHERE table_schema=DATABASE()`)
	if err != nil {
		return s, err
	}
	if len(cols) == 0 {
		s.Source = "empty"
		s.Blocked = []string{"install on the empty database first"}
		return s, nil
	}
	observed := map[string]string{}
	for _, c := range cols {
		t, k := c.S("tbl"), c.S("col")
		observed[t+"."+k] = strings.Join([]string{t, k, c.S("typ"), c.S("nullable"), c.S("def"), c.S("ext")}, "|")
	}
	idx, err := Rows(ctx, q, `SELECT table_name AS tbl,index_name AS idx,non_unique AS nu,GROUP_CONCAT(CONCAT(column_name,IFNULL(CONCAT(':',sub_part),'')) ORDER BY seq_in_index) AS cols FROM information_schema.statistics WHERE table_schema=DATABASE() GROUP BY table_name,index_name,non_unique`)
	if err != nil {
		return s, err
	}
	actual := map[string]string{}
	for _, r := range idx {
		actual[r.S("tbl")+"."+r.S("idx")] = r.S("nu") + "|" + r.S("cols")
	}
	all := steps()
	for i, step := range all {
		found := observed[step.table+"."] != ""
		switch {
		case step.index != "":
			found = actual[step.table+"."+step.index] != ""
		case strings.HasPrefix(step.query, "ALTER"):
			found = observed[step.table+".source_version"] != ""
		default:
			found = observed[step.table+"."+strings.Split(targetShape.primary[step.table], ",")[0]] != ""
		}
		if !found {
			break
		}
		s.Progress = i + 1
	}
	s.missingBlock = make(map[string]bool)
	s.legacyBlocks(observed, actual)
	expected := prefix(s.Progress)
	block := func(msg string) { s.Blocked = append(s.Blocked, msg) }
	for t, fields := range expected.columns {
		for k, want := range fields {
			key := t + "." + k
			got, exists := observed[key]
			if !exists {
				if key == "node.nft_exit_ip" {
					s.MissingExit = true
				}
				block("missing column " + key)
				continue
			}
			delete(observed, key)
			if got == want {
				continue
			}
			x, y := strings.Split(got, "|"), strings.Split(want, "|")
			// v1.1.7 installations upgraded through v1.9.9 can retain the
			// original signed auto-increment INT. All other attributes must match.
			if s.Progress == 0 && key == "statistics_flow.id" && (x[2] == "int(10)" || x[2] == "int(11)" || x[2] == "int") && y[2] == "bigint(20)" {
				x[2] = y[2]
				s.widenStatistics = true
				s.Notes = append(s.Notes, "迁入时将 statistics_flow.id 扩展为 BIGINT")
			}
			if strings.HasPrefix(y[2], "int(") || strings.HasPrefix(y[2], "bigint(") {
				if strings.Split(y[2], "(")[0] == strings.Split(x[2], "(")[0] && !strings.Contains(x[2], " ") {
					x[2] = y[2]
				}
			}
			if strings.Join(x, "|") != want {
				block(fmt.Sprintf("column %s requires %s nullable=%s default=%s", key, y[2], y[3], y[4]))
			}
		}
	}
	for k := range observed {
		block("unexpected column " + k)
	}
	for k, want := range expected.indexes {
		if actual[k] != want {
			block("missing or incompatible index " + k)
		}
		delete(actual, k)
	}
	for k := range actual {
		block("unexpected index " + k)
	}
	engines, err := Rows(ctx, q, "SELECT table_name AS tbl,engine,table_collation AS coll FROM information_schema.tables WHERE table_schema=DATABASE()")
	if err != nil {
		return s, err
	}
	for _, t := range engines {
		if s.Progress == 0 && t.S("engine") == "InnoDB" && (t.S("tbl") == "tunnel_sync" || t.S("tbl") == "limiter_cleanup") && (strings.HasPrefix(t.S("coll"), "latin1_") || strings.HasPrefix(t.S("coll"), "utf8_") || strings.HasPrefix(t.S("coll"), "utf8mb3_")) {
			s.convert = append(s.convert, t.S("tbl"))
			s.Notes = append(s.Notes, "迁入时转换 "+t.S("tbl")+" 为 utf8mb4")
			continue
		}
		if t.S("engine") != "InnoDB" || !strings.HasPrefix(t.S("coll"), "utf8mb4_") {
			block("unsupported engine/charset " + t.S("tbl"))
		}
	}
	sort.Strings(s.Blocked)
	if len(s.Blocked) > 0 {
		s.Source = "unknown"
		return s, nil
	}
	n, err := Scalar(ctx, q, "SELECT COUNT(*) FROM vite_config WHERE name=?", InstallationMarker)
	if err != nil {
		return s, err
	}
	switch {
	case s.Progress == 0 && n == 0:
		s.Source = "legacy"
	case s.Progress == len(all):
		origins, e := Rows(ctx, q, "SELECT * FROM v2_origin")
		if e != nil {
			return s, e
		}
		if len(origins) == 0 && n == 0 {
			s.Source = "migrating"
			break
		}
		if len(origins) != 1 || origins[0].I("id") != 1 || origins[0].S("build_id") != BuildID {
			block("unrecognized v2 origin")
			break
		}
		s.Source = origins[0].S("source_version")
		if s.Source != "fresh" && s.Source != "1.9.9" {
			block("missing installation source")
		} else if n > 0 {
			s.Source = "active"
		}
	case n != 0:
		s.Source = "development"
		block("unreleased development site")
	default:
		s.Source = "migrating"
	}
	return s, nil
}
func Ready(ctx context.Context, q Queryer) error {
	s, err := CheckSchema(ctx, q)
	if err != nil {
		return err
	}
	if len(s.Blocked) > 0 {
		return fmt.Errorf("数据库结构不兼容，先执行 migrate check (%s)", s.Blocked[0])
	}
	if s.Source != "active" && s.Source != "fresh" && s.Source != "1.9.9" {
		return fmt.Errorf("安装或迁移尚未完成 (%s)", s.Source)
	}
	if s.MissingExit {
		return fmt.Errorf("缺少 node.nft_exit_ip，先执行 migrate check")
	}
	return nil
}
