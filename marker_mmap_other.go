//go:build !linux && !darwin

package cqlite

import "os"

func mmapMarkerFile(f *os.File, size int) []byte { return nil }

func munmapMarker(data []byte) {}
