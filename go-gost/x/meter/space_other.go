//go:build !linux

package meter

// Node operation requires Linux storage and directory sync semantics.
func freeBytes(string) (uint64, error) { return 0, ErrStorage }
