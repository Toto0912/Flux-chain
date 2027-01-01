package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Hold the same lock used for schema migration on a dedicated connection.
// A disconnected lease can only be reacquired by a new process.
type Writer struct {
	mu         sync.Mutex
	c          *sql.Conn
	DB, Server string
}

func Exclusive(ctx context.Context, db *DB) (*Writer, error) {
	c, err := db.LockConn(ctx)
	if err != nil {
		return nil, err
	}
	w := &Writer{c: c}
	var id string
	var locked int
	if err = c.QueryRowContext(ctx, "SELECT DATABASE(),@@server_uuid,GET_LOCK(CONCAT('fc2:',SHA1(DATABASE())),0)").Scan(&w.DB, &id, &locked); err != nil || locked != 1 || id == "" {
		c.Close()
		return nil, errors.New("当前数据库已有面板或迁移程序执行，无法取得唯一写入权")
	}
	w.Server = fmt.Sprintf("%x", sha256.Sum256([]byte(id)))[:24]
	return w, nil
}
func (w *Writer) Check(ctx context.Context) error {
	// One connection owns the server-side lock. Protect QueryRow through Scan,
	// and do not let cancellation of a CLI client close the shared connection.
	w.mu.Lock()
	defer w.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	t, done := context.WithTimeout(context.Background(), 2*time.Second)
	defer done()
	started := time.Now()
	own, e := Scalar(t, w.c, "SELECT IS_USED_LOCK(CONCAT('fc2:',SHA1(DATABASE())))=CONNECTION_ID()")
	if elapsed := time.Since(started); elapsed >= time.Second || e != nil || own != 1 {
		slog.Warn("database writer verification", "duration", elapsed, "query_failed", e != nil, "owner", own == 1)
	}
	if e != nil || own != 1 {
		return errors.New("数据库独占连接已丢失，已停止本次接管")
	}
	return ctx.Err()
}
func (w *Writer) Watch(ctx context.Context, stop context.CancelFunc) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if w.Check(ctx) != nil {
				if ctx.Err() == nil {
					slog.Error("database writer lock lost; stopping panel")
				}
				stop()
				return
			}
		}
	}
}
func (w *Writer) Close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	w.c.ExecContext(ctx, "SELECT RELEASE_LOCK(CONCAT('fc2:',SHA1(DATABASE())))")
	w.c.Close()
}
