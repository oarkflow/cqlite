//go:build linux || darwin

package cqlite

import (
	"os"
	"syscall"
)

func mmapMarkerFile(f *os.File, size int) []byte {
	data, err := syscall.Mmap(int(f.Fd()), 0, size, syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil
	}
	return data
}

func munmapMarker(data []byte) {
	_ = syscall.Munmap(data)
}
