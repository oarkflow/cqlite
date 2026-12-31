package lsm

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// lockDir takes the directory for one DB by opening a file nobody else may
// open while it is held.
func lockDir(dir string) (*os.File, error) {
	path := filepath.Join(dir, "LOCK")
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(name, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if errors.Is(err, syscall.Errno(32)) { // ERROR_SHARING_VIOLATION
		return nil, ErrLocked
	}
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(h), path), nil
}
