//go:build dbtest

package billing

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/Toto0912/Flux-chain/panel/internal/settings"
	"github.com/Toto0912/Flux-chain/panel/internal/store"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-sql-driver/mysql"
)

// Use the disposable MySQL database, including real transactions. Only the
// candidate timeout and the lost response AFTER COMMIT are injected here.
type receiptFaults struct {
	driver.Connector
	queries       atomic.Int32
	timeout, drop atomic.Bool
}
type receiptConn struct {
	driver.Conn
	f *receiptFaults
}
type lostCommit struct {
	driver.Tx
	f *receiptFaults
}

func (f *receiptFaults) Connect(ctx context.Context) (driver.Conn, error) {
	c, err := f.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &receiptConn{c, f}, nil
}
func (c *receiptConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if q == receiptCandidates {
		c.f.queries.Add(1)
		if c.f.timeout.Load() {
			return nil, context.DeadlineExceeded
		}
	}
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
}
func (c *receiptConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, e := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if e != nil {
		return nil, e
	}
	return &lostCommit{tx, c.f}, nil
}
func (t *lostCommit) Commit() error {
	if err := t.Tx.Commit(); err != nil {
		return err
	}
	if t.f.drop.Swap(false) {
		return errors.New("fixture lost COMMIT response")
	}
	return nil
}

func (u *billTest) withReceiptFaults() (*store.DB, *receiptFaults) {
	u.Helper()
	cfg, e := settings.Load()
	u.ok(e)
	m := mysql.NewConfig()
	m.Net, m.Addr, m.User, m.Passwd, m.DBName = "tcp", cfg.Host, cfg.User, cfg.Password, "fc2_test_billing"
	m.ParseTime, m.Loc, m.ClientFoundRows = true, cfg.Zone, true
	driver, e := mysql.NewConnector(m)
	u.ok(e)
	f := &receiptFaults{Connector: driver}
	db := sql.OpenDB(f)
	u.Cleanup(func() { db.Close() })
	return &store.DB{DB: db}, f
}

func TestReceiptFaults(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 9))
	key := u.m.Stream.Key()
	tail := u.series(1, 127, wire.Position{})[126]
	p := u.pack(tail.DueAt, tail.RawEnd, 128, 128, wire.Position{D: 1024, U: 512})
	dir := t.TempDir()
	r := OpenReceiptRotation(dir, "lab", true)
	db, f := u.withReceiptFaults()
	submit := func() (wire.SettlementResult, error) { return r.Settle(u.ctx, db, u.m.Stream.Site, p, p.DueAt) }
	verify := func(n, rows int64) {
		t.Helper()
		u.totals(n*1536, n*1536, n*1536)
		u.eq(n*1536, "SELECT SUM(flow) FROM statistics_flow WHERE user_id=?", u.uid)
		u.eq(n, "SELECT last_seq FROM meter_stream WHERE stream_key=? AND raw_d=? AND raw_u=? AND charged_d=? AND charged_u=?", key, n*1024, n*512, n*1024, n*512)
		u.countReceipts(rows)
	}
	fail := func() {
		t.Helper()
		got, err := submit()
		if err == nil || got.ACK != nil {
			t.Fatal("unexpected confirmation on error")
		}
		verify(127, 127)
	}
	// The same packet first fails to insert, then hits a failing delete.
	for _, op := range []string{"INSERT", "DELETE"} {
		func() {
			u.exec("CREATE TRIGGER r3_fault BEFORE " + op + " ON meter_receipt FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture fault'")
			defer u.exec("DROP TRIGGER r3_fault")
			fail()
			if op == "DELETE" {
				fail()
			}
		}()
	}
	if s := r.Status(); s.Failures != 2 || s.Deleted != 0 || s.LastError != "delete" || s.Consecutive != 2 {
		t.Fatalf("bad rollback counters %+v", s)
	}
	f.timeout.Store(true)
	fail()
	if s := r.Status(); s.Timeouts != 1 || s.LastError != "select" || s.Consecutive != 3 {
		t.Fatalf("timeout %+v", s)
	}
	// A broken candidate query must not run even after a panel restart.
	u.ok(r.SetPaused(true))
	r = OpenReceiptRotation(dir, "lab", false)
	n := f.queries.Load()
	got, e := submit()
	u.ok(e)
	if got.ACK == nil || r.Status().State != "paused" || f.queries.Load() != n {
		t.Fatal("paused settlement blocked or still cleaning")
	}
	verify(128, 128)
	if again, e := submit(); e != nil || again.ACK == nil || *again.ACK != *got.ACK {
		t.Fatal("lost paused ACK")
	}
	f.timeout.Store(false)
	u.ok(r.SetPaused(false))
	r = OpenReceiptRotation(dir, "lab", false)
	// Termination triggers a new page even after the pause. The reply is
	// lost after MySQL committed. The caller must not guess rollback.
	p = u.terminal(129, 129, p.DueAt, p.RawEnd)
	f.drop.Store(true)
	got, e = submit()
	if !errors.Is(e, store.ErrCommit) || errors.Is(e, ErrRollback) || got.ACK != nil {
		t.Fatalf("indeterminate COMMIT: %+v %v", got, e)
	}
	if s := r.Status(); s.UnknownCommits != 1 || s.Deleted != 0 {
		t.Fatalf("unknown committed as known: %+v", s)
	}
	u.countReceipts(66) // skipped 1..64 plus 128..129
	u.eq(129, "SELECT last_seq FROM meter_stream WHERE stream_key=?", key)
	u.eq(128*1536, "SELECT SUM(flow) FROM statistics_flow WHERE user_id=?", u.uid)
	got, e = submit()
	u.ok(e)
	if got.ACK == nil || !got.ACK.Matches(p) || f.queries.Load() != n+1 {
		t.Fatal("retry did not resolve original terminal")
	}
	if v := u.sweep(r, false, 10); v.Deleted != 64 || v.Eligible != 64 {
		t.Fatal("failed to reconcile paused group", v)
	}
	u.countReceipts(2)
	if v := u.sweep(r, true, 10); v.Deleted != 0 || v.Eligible != 0 {
		t.Fatal("still behind", v)
	}
	u.confirmedEnd(true)
	u.totals(128*1536, 128*1536, 128*1536)
}

func TestReceiptPauseInFlight(t *testing.T) {
	u := billSite(t, "nftables", "1", 1, 1, 15, date(5, 10))
	p := u.series(1, 2, wire.Position{})[1]
	end := u.terminal(3, 3, p.DueAt, p.RawEnd)
	dir := t.TempDir()
	r := OpenReceiptRotation(dir, "lab", true)
	v, err := r.settle(u.ctx, u.db, u.m.Stream.Site, end, end.DueAt, func() error {
		if e := r.SetPaused(true); e != nil {
			return e
		}
		if r.Status().State != "stopping" || r.SetPaused(false) == nil {
			return errors.New("resume raced the last commit")
		}
		return nil
	})
	u.ok(err)
	if v.ACK == nil || r.Status().State != "paused" || r.Status().Deleted != 1 {
		t.Fatalf("pause in flight: %+v", r.Status())
	}
	u.countReceipts(2)
}

func TestReceiptPauseStorageFailure(t *testing.T) {
	u := billSite(t, "gost", "1", 1, 1, 15, date(5, 11))
	dir := t.TempDir()
	// Keep the previously valid active file intact while making creation
	// of the replacement checkpoint fail, even if tests run as root.
	active := OpenReceiptRotation(dir, "lab", true)
	r := StartReceiptRotation(u.ctx, u.db, dir, "lab")
	if active.Status().State != "active" || r.Status().State != "active" {
		t.Fatal("not active")
	}
	r.path = filepath.Join(r.path, "unwritable")
	for i := 0; i < 2; i++ {
		if r.SetPaused(true) == nil || r.Status().State != "persistence_error" || r.begin() {
			t.Fatal("uncertain pause")
		}
	}
	u.eq(1, "SELECT COUNT(*) FROM vite_config WHERE name=?", receiptPauseMarker)
	r = StartReceiptRotation(u.ctx, u.db, dir, "lab")
	if r.begin() || r.SetPaused(false) == nil || r.Status().State != "persistence_error" {
		t.Fatal("restarted with stale active file")
	}
	u.ok(r.SetPaused(true))
	u.eq(0, "SELECT COUNT(*) FROM vite_config WHERE name=?", receiptPauseMarker)
	if StartReceiptRotation(u.ctx, u.db, dir, "lab").Status().State != "paused" {
		t.Fatal("pause not durable")
	}
	u.ok(r.SetPaused(false))
	if StartReceiptRotation(u.ctx, u.db, dir, "lab").Status().State != "active" {
		t.Fatal("resume not durable")
	}
}
