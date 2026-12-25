//go:build linux

package fusefs

import (
	"fmt"
	"os"
	"syscall"
	"unsafe"

	"github.com/oarkflow/cqlite/objectstore"
)

// Mount mounts bucket at mountpoint via /dev/fuse and the mount(2) syscall
// (the same dance libfuse performs, minus the library). It requires
// /dev/fuse access and mount privileges (root, or user namespaces /
// fusermount-style setup). NOTE: untested on the build VM, which has no
// /dev/fuse — the protocol layer is socketpair-tested, this syscall path
// is not. Close unmounts with MNT_DETACH.
func Mount(store *objectstore.Store, bucket, mountpoint string) (*MountHandle, error) {
	fs, err := newFilesystem(store, bucket)
	if err != nil {
		return nil, err
	}
	st, err := os.Stat(mountpoint)
	if err != nil {
		return nil, fmt.Errorf("fusefs: mountpoint: %w", err)
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("fusefs: mountpoint %q is not a directory", mountpoint)
	}
	f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("fusefs: open /dev/fuse (kernel FUSE unavailable?): %w", err)
	}
	opts := fmt.Sprintf("fd=%d,rootmode=%o,user_id=%d,group_id=%d,default_permissions",
		f.Fd(), 0o40755, os.Getuid(), os.Getgid())
	src, err := syscall.BytePtrFromString("cqlite")
	if err != nil {
		f.Close()
		return nil, err
	}
	target, err := syscall.BytePtrFromString(mountpoint)
	if err != nil {
		f.Close()
		return nil, err
	}
	fstype, err := syscall.BytePtrFromString("fuse")
	if err != nil {
		f.Close()
		return nil, err
	}
	data, err := syscall.BytePtrFromString(opts)
	if err != nil {
		f.Close()
		return nil, err
	}
	const msNosuid = 2
	const msNodev = 4
	_, _, errno := syscall.Syscall6(syscall.SYS_MOUNT,
		uintptr(unsafe.Pointer(src)),
		uintptr(unsafe.Pointer(target)),
		uintptr(unsafe.Pointer(fstype)),
		uintptr(msNosuid|msNodev),
		uintptr(unsafe.Pointer(data)),
		0)
	if errno != 0 {
		f.Close()
		return nil, fmt.Errorf("fusefs: mount %q: %w (needs root or user-namespace FUSE)", mountpoint, errno)
	}
	m := &MountHandle{
		fs:   fs,
		conn: f,
		done: make(chan struct{}),
		unmount: func() error {
			target, err := syscall.BytePtrFromString(mountpoint)
			if err != nil {
				return err
			}
			const mntDetach = 2
			_, _, errno := syscall.Syscall(syscall.SYS_UMOUNT2,
				uintptr(unsafe.Pointer(target)), uintptr(mntDetach), 0)
			if errno != 0 {
				return fmt.Errorf("fusefs: unmount %q: %w", mountpoint, errno)
			}
			return nil
		},
	}
	srv := &server{fs: fs, w: f}
	go func() {
		m.serveErr = srv.servePacket(f)
		close(m.done)
	}()
	return m, nil
}
