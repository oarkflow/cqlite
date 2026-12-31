//go:build unix

package keys

import "syscall"

const windows = false

// DisableCoreDumps keeps a crash from writing keys in memory to disk.
func DisableCoreDumps() error {
	return syscall.Setrlimit(syscall.RLIMIT_CORE, &syscall.Rlimit{})
}
