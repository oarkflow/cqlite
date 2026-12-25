//go:build !linux

package fusefs

import (
	"fmt"
	"runtime"

	"github.com/oarkflow/cqlite/objectstore"
)

// Mount always fails off Linux: there is no /dev/fuse kernel protocol to
// speak (macOS FUSE is a third-party kernel extension). Use WebDAV or FTP
// from server/fsapi instead — both mount natively on macOS/Windows.
func Mount(store *objectstore.Store, bucket, mountpoint string) (*MountHandle, error) {
	return nil, fmt.Errorf("%w (GOOS=%s, mountpoint=%q)", ErrUnsupported, runtime.GOOS, mountpoint)
}
