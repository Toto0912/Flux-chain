package meter

import "syscall"

func freeBytes(path string) (uint64, error) {
	var st syscall.Statfs_t
	e := syscall.Statfs(path, &st)
	return st.Bavail * uint64(st.Bsize), e
}
