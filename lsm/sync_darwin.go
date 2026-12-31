package lsm

import (
	"os"
	"syscall"
)

// dataSync is fsync(2): the data reaches the drive, but not necessarily stable
// media. os.File.Sync issues F_FULLFSYNC here, which does.
func dataSync(f *os.File) error { return syscall.Fsync(int(f.Fd())) }
