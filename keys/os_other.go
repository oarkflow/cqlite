//go:build !unix

package keys

import (
	"errors"
	"runtime"
)

const windows = runtime.GOOS == "windows"

// DisableCoreDumps is not available here.
func DisableCoreDumps() error { return errors.New("keys: cannot disable core dumps on this system") }
