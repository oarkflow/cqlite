//go:build !darwin && !linux

package lsm

import "os"

func dataSync(f *os.File) error { return f.Sync() }
