package wal

import (
	"bytes"
	"compress/flate"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"io"
	"sync"
)

// Payload transform flags stored in the high bits of the record type byte.
// The low 6 bits keep the RecordType, so old readers reject unknown types
// rather than misinterpreting transformed payloads.
const (
	flagEncrypted  = 0x80
	flagCompressed = 0x40
	typeMask       = 0x3F
)

// Options configures payload transforms for a Log.
type Options struct {
	// Key, when 32 bytes, encrypts every record payload with AES-256-GCM.
	Key []byte
	// Compress flate-compresses payloads larger than 256 bytes when that
	// shrinks them.
	Compress bool
}

func (o Options) seal(data []byte) ([]byte, byte, error) {
	var flags byte
	out := data
	if o.Compress && len(data) > 256 {
		if compressed := flateCompress(data); len(compressed) < len(data) {
			out = compressed
			flags |= flagCompressed
		}
	}
	if len(o.Key) > 0 {
		gcm, err := newGCM(o.Key)
		if err != nil {
			return nil, 0, err
		}
		nonce := make([]byte, gcm.NonceSize())
		if _, err := rand.Read(nonce); err != nil {
			return nil, 0, err
		}
		out = gcm.Seal(nonce, nonce, out, nil)
		flags |= flagEncrypted
	}
	return out, flags, nil
}

func (o Options) open(data []byte, flags byte) ([]byte, error) {
	out := data
	if flags&flagEncrypted != 0 {
		if len(o.Key) == 0 {
			return nil, errors.New("wal record is encrypted but no key configured")
		}
		gcm, err := newGCM(o.Key)
		if err != nil {
			return nil, err
		}
		if len(out) < gcm.NonceSize() {
			return nil, errors.New("wal encrypted record too short")
		}
		plain, err := gcm.Open(nil, out[:gcm.NonceSize()], out[gcm.NonceSize():], nil)
		if err != nil {
			return nil, errors.New("wal record decryption failed (wrong key or corruption)")
		}
		out = plain
	}
	if flags&flagCompressed != 0 {
		r := flate.NewReader(bytes.NewReader(out))
		plain, err := io.ReadAll(io.LimitReader(r, maxRecordDataSize+1))
		_ = r.Close()
		if err != nil {
			return nil, err
		}
		if len(plain) > maxRecordDataSize {
			return nil, errors.New("wal decompressed record too large")
		}
		out = plain
	}
	return out, nil
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

var flateWriterPool = sync.Pool{
	New: func() any {
		w, _ := flate.NewWriter(io.Discard, flate.BestSpeed)
		return w
	},
}

func flateCompress(data []byte) []byte {
	var buf bytes.Buffer
	w := flateWriterPool.Get().(*flate.Writer)
	w.Reset(&buf)
	_, _ = w.Write(data)
	_ = w.Close()
	flateWriterPool.Put(w)
	return buf.Bytes()
}
