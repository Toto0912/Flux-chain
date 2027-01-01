//go:build linux

package authority

import (
	"golang.org/x/sys/unix"
)

func ClockTrusted() bool {
	var t unix.Timex
	_, e := unix.Adjtimex(&t)
	return e == nil && t.Status&unix.STA_UNSYNC == 0
}
