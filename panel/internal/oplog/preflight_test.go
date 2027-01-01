package oplog

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPreflightFallback(t *testing.T) {
	state := t.TempDir()
	bad := filepath.Join(state, "file")
	if e := os.WriteFile(bad, []byte("test"), 0600); e != nil {
		t.Fatal(e)
	}
	t.Setenv("LOG_DIR", bad)
	if x := Preflight(state); !strings.Contains(x, filepath.Join(state, "logs")) {
		t.Fatal(x)
	}
	entries, e := os.ReadDir(filepath.Join(state, "logs"))
	if e != nil || len(entries) != 0 {
		t.Fatal(e, entries)
	}
}
