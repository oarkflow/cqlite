//go:build !darwin

package objectstore

import "os"

// syncBeforeRename makes a new file's contents durable before the rename that
// publishes it.
func syncBeforeRename(f *os.File) error { return f.Sync() }
