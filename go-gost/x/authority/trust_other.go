//go:build !linux

package authority

func ClockTrusted() bool { return false }
