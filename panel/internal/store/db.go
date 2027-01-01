// Package store uses explicit MySQL statements and short transactions.
// It never infers migrations from Go type definitions.
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/go-sql-driver/mysql"
)

type DB struct {
	*sql.DB
	locks *sql.DB
}

// LockConn is for the writer and the bot poller. Both may hold a named
// MySQL lock for the entire process lifetime, even with DB_POOL_MAX=1.
func (d *DB) LockConn(ctx context.Context) (*sql.Conn, error) { return d.locks.Conn(ctx) }

func (d *DB) Close() error { return errors.Join(d.locks.Close(), d.DB.Close()) }

type Queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func Open(ctx context.Context, cfg settings.Config) (*DB, error) {
	m := mysql.NewConfig()
	m.Net = "tcp"
	m.Addr = cfg.Host
	m.DBName = cfg.Name
	m.User = cfg.User
	m.Passwd = cfg.Password
	m.Loc = cfg.Zone
	m.ParseTime = true
	m.ClientFoundRows = true
	m.Timeout = 4 * time.Second
	m.ReadTimeout = 15 * time.Second
	m.WriteTimeout = 10 * time.Second
	m.Params = map[string]string{"charset": "utf8mb4", "time_zone": "'+08:00'"}
	connector, err := mysql.NewConnector(m)
	if err != nil {
		return nil, errors.New("数据库配置错误")
	}
	d := sql.OpenDB(connector)
	d.SetMaxOpenConns(cfg.Pool)
	d.SetMaxIdleConns(cfg.Pool)
	d.SetConnMaxLifetime(5 * time.Minute)
	if err = d.PingContext(ctx); err != nil {
		d.Close()
		return nil, errors.New("无法连接数据库，请检查地址、用户和数据库权限")
	}
	locks := sql.OpenDB(connector)
	locks.SetMaxIdleConns(0) // Never return a named lock to the next borrower.
	locks.SetMaxOpenConns(3)
	return &DB{d, locks}, nil
}

// ErrCommit marks an indeterminate outcome. Do not tell a reporting agent
// that a transaction rolled back if the COMMIT reply may have been lost.
var ErrCommit = errors.New("transaction commit unconfirmed")
var ErrConflict = errors.New("concurrent update")

func (d *DB) Tx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := d.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fn(tx); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return errors.Join(ErrCommit, err)
	}
	return nil
}
func Duplicate(err error) bool {
	var e *mysql.MySQLError
	return errors.As(err, &e) && e.Number == 1062
}

// Row keeps BIGINT as int64 and DECIMAL as text-backed json.Number.
type Row map[string]any

func String(v any) string {
	switch n := v.(type) {
	case nil:
		return ""
	case []byte:
		return string(n)
	case string:
		return n
	default:
		return fmt.Sprint(v)
	}
}
func Int(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case bool:
		if n {
			return 1
		}
		return 0
	}
	i, err := strconv.ParseInt(String(v), 10, 64)
	if err != nil {
		return 0
	}
	return i
}
func (r Row) S(k string) string  { return String(r[k]) }
func (r Row) I(k string) int64   { return Int(r[k]) }
func (r Row) Has(k string) bool  { _, ok := r[k]; return ok }
func (r Row) Bool(k string) bool { return r.I(k) == 1 || r.S(k) == "true" }
func (r Row) Copy() Row {
	v := make(Row, len(r))
	for k, a := range r {
		v[k] = a
	}
	return v
}
func Camel(name string) string {
	parts := strings.Split(name, "_")
	for i := 1; i < len(parts); i++ {
		if len(parts[i]) > 0 {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	return strings.Join(parts, "")
}
func (r Row) View(exclude ...string) Row {
	out := make(Row, len(r))
outer:
	for k, v := range r {
		switch k {
		case "secret", "pwd", "subscription_hash", "bot_token_enc", "request_digest", "payload":
			continue
		}
		for _, f := range exclude {
			if f == k {
				continue outer
			}
		}
		out[Camel(k)] = v
	}
	return out
}
func Rows(ctx context.Context, q Queryer, query string, args ...any) ([]Row, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	types, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	vals, ptr := make([]any, len(types)), make([]any, len(types))
	for i := range vals {
		ptr[i] = &vals[i]
	}
	result := make([]Row, 0)
	for rows.Next() {
		if err = rows.Scan(ptr...); err != nil {
			return nil, err
		}
		row := make(Row, len(types))
		for i, f := range types {
			v := vals[i]
			if v != nil {
				switch f.DatabaseTypeName() {
				case "TINYINT", "INT", "BIGINT", "SMALLINT", "MEDIUMINT", "YEAR":
					v, err = strconv.ParseInt(String(v), 10, 64)
					if err != nil {
						return nil, fmt.Errorf("invalid integral field %s", f.Name())
					}
				case "DECIMAL", "FLOAT", "DOUBLE":
					v = json.Number(String(v))
				default:
					if b, ok := v.([]byte); ok {
						v = string(b)
					}
				}
			}
			row[f.Name()] = v
		}
		result = append(result, row)
	}
	return result, rows.Err()
}
func One(ctx context.Context, q Queryer, query string, args ...any) (Row, error) {
	rows, err := Rows(ctx, q, query, args...)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, sql.ErrNoRows
	}
	if len(rows) > 1 {
		return nil, errors.New("non-unique result")
	}
	return rows[0], nil
}
func Scalar(ctx context.Context, q Queryer, query string, args ...any) (int64, error) {
	var result int64
	err := q.QueryRowContext(ctx, query, args...).Scan(&result)
	return result, err
}
func Setting(ctx context.Context, q Queryer, name, fallback string) (string, error) {
	var result string
	err := q.QueryRowContext(ctx, "SELECT value FROM vite_config WHERE name=?", name).Scan(&result)
	if errors.Is(err, sql.ErrNoRows) {
		return fallback, nil
	}
	return result, err
}
func In(n int) string {
	if n == 0 {
		return "(NULL)"
	}
	return "(" + strings.Repeat("?,", n-1) + "?)"
}
func Ident(k string) string {
	if k == "" || strings.Trim(k, "abcdefghijklmnopqrstuvwxyz_0123456789") != "" {
		panic("invalid internal column")
	}
	return "`" + k + "`"
}
func fields(table string, values Row) (string, []any) {
	if len(values) == 0 {
		panic("empty internal row")
	}
	fields := make([]string, 0, len(values))
	args := make([]any, 0, len(values))
	for k := range values {
		fields = append(fields, k)
	}
	sort.Strings(fields)
	for i, k := range fields {
		if _, ok := columns[table][k]; !ok {
			panic("unknown internal column " + table + "." + k)
		}
		args = append(args, values[k])
		fields[i] = Ident(k) + "=?"
	}
	return strings.Join(fields, ","), args
}

// Insert and Update only accept field lists built inside repositories.
// Never pass a decoded HTTP body as values or as a where clause.
func Insert(ctx context.Context, q Queryer, table string, values Row) (int64, error) {
	set, args := fields(table, values)
	r, err := q.ExecContext(ctx, "INSERT INTO "+Ident(table)+" SET "+set, args...)
	if err != nil {
		return 0, err
	}
	return r.LastInsertId()
}
func Update(ctx context.Context, q Queryer, table string, values Row, where string, keys ...any) error {
	set, args := fields(table, values)
	r, err := q.ExecContext(ctx, "UPDATE "+Ident(table)+" SET "+set+" WHERE "+where, append(args, keys...)...)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrConflict
	}
	return nil
}
func RequireOne(ctx context.Context, q Queryer, query string, args ...any) error {
	r, err := q.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrConflict
	}
	return nil
}
