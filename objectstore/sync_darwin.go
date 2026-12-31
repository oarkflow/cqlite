package objectstore

import (
	"os"
	"syscall"
)

// fBarrierFsync is F_BARRIERFSYNC: write the file out and keep it ahead of
// anything written later, without flushing the drive's cache.
const fBarrierFsync = 85

// syncBeforeRename makes a new file's contents reach the drive before the
// rename that publishes it. The directory sync that follows the rename is a
// full flush, which makes both durable.
func syncBeforeRename(f *os.File) error {
	if _, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), fBarrierFsync, 0); errno != 0 {
		return f.Sync() // a filesystem without barriers
	}
	return nil
}
