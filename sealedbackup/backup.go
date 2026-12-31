// Package sealedbackup archives data directories — database, objects, KV,
// platform — into one stream authenticated with HMAC-SHA-256, and restores
// only what verifies.
//
// Stop whatever is writing the directory first: a copy of a changing store is
// not a backup. The archive is not encrypted; encrypt the stores, or the
// stream, if the destination is not trusted with their contents.
package sealedbackup

import (
	"archive/tar"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

var ErrTampered = errors.New("sealedbackup: the archive does not verify")

const trailer = "cqlite-backup-mac1"

// Create writes the directory to w.
func Create(w io.Writer, dir string, key []byte) error {
	if len(key) < 32 {
		return errors.New("sealedbackup: the key needs at least 32 bytes")
	}
	mac := hmac.New(sha256.New, key)
	tw := tar.NewWriter(io.MultiWriter(w, mac))
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == dir {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		h := &tar.Header{Name: filepath.ToSlash(rel), Mode: 0o600, Format: tar.FormatPAX}
		switch {
		case d.IsDir():
			h.Typeflag, h.Name, h.Mode = tar.TypeDir, h.Name+"/", 0o700
			return tw.WriteHeader(h)
		case !d.Type().IsRegular():
			return fmt.Errorf("sealedbackup: %s is not a regular file", rel)
		case d.Name() == "LOCK" || d.Name() == "db.lock" || d.Name() == "db.write.lock":
			return nil
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			return err
		}
		h.Typeflag, h.Size = tar.TypeReg, info.Size()
		if err := tw.WriteHeader(h); err != nil {
			return err
		}
		_, err = io.CopyN(tw, f, info.Size())
		return err
	})
	if err = errors.Join(err, tw.Close()); err != nil {
		return err
	}
	_, err = w.Write(mac.Sum([]byte(trailer)))
	return err
}

// Verify checks a backup file.
func Verify(file string, key []byte) error {
	f, _, err := verified(file, key)
	if err == nil {
		f.Close()
	}
	return err
}

// verified opens the file and returns the length of the authenticated part.
func verified(file string, key []byte) (*os.File, int64, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, 0, err
	}
	fail := func(err error) (*os.File, int64, error) { f.Close(); return nil, 0, err }
	info, err := f.Stat()
	if err != nil {
		return fail(err)
	}
	n := info.Size() - int64(len(trailer)+sha256.Size)
	if n < 0 || len(key) < 32 {
		return fail(ErrTampered)
	}
	mac := hmac.New(sha256.New, key)
	if _, err := io.Copy(mac, io.NewSectionReader(f, 0, n)); err != nil {
		return fail(err)
	}
	got := make([]byte, len(trailer)+sha256.Size)
	if _, err := f.ReadAt(got, n); err != nil {
		return fail(err)
	}
	if !hmac.Equal(got, mac.Sum([]byte(trailer))) {
		return fail(ErrTampered)
	}
	return f, n, nil
}

// Restore verifies the whole archive, then extracts it into dest, which must be
// empty or absent. Nothing is written if it does not verify.
func Restore(file, dest string, key []byte) error {
	f, n, err := verified(file, key)
	if err != nil {
		return err
	}
	defer f.Close()
	if entries, err := os.ReadDir(dest); err == nil && len(entries) > 0 {
		return fmt.Errorf("sealedbackup: %s is not empty", dest)
	}
	if err := os.MkdirAll(dest, 0o700); err != nil {
		return err
	}
	root, err := os.OpenRoot(dest) // no entry can reach outside
	if err != nil {
		return err
	}
	defer root.Close()
	tr := tar.NewReader(io.NewSectionReader(f, 0, n))
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.FromSlash(h.Name)
		if h.Typeflag == tar.TypeDir {
			if err := root.Mkdir(filepath.Clean(name), 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
				return err
			}
			continue
		}
		out, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		_, err = io.Copy(out, tr)
		if err == nil {
			err = out.Sync()
		}
		if err = errors.Join(err, out.Close()); err != nil {
			return err
		}
	}
}
