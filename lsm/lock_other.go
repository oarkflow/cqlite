//go:build !unix && !windows

package lsm

import "os"

// lockDir does nothing where the platform has no file locks.
func lockDir(string) (*os.File, error) { return nil, nil }
