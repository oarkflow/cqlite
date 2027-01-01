package cqlite

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/internal/pager"
	"github.com/oarkflow/cqlite/internal/wal"
)

// dbMeta is the durable database header stored in db.meta.json inside the
// storage directory. It records the format version, page size, database
// identity and encryption parameters so opening with incompatible options
// fails loudly instead of corrupting data.
type dbMeta struct {
	FormatVersion int       `json:"format_version"`
	Version       string    `json:"version"`
	UUID          string    `json:"uuid"`
	PageSize      int       `json:"page_size"`
	CreatedAt     time.Time `json:"created_at"`
	Encrypted     bool      `json:"encrypted,omitempty"`
	// Salt/Iterations/Verifier implement passphrase key derivation and
	// wrong-key detection. Verifier is AES-GCM(key, "cqlite-verifier-v2").
	Salt       string `json:"salt,omitempty"`
	Iterations int    `json:"iterations,omitempty"`
	Verifier   string `json:"verifier,omitempty"`
	Compressed bool   `json:"compressed,omitempty"`
}

const (
	metaFileName     = "db.meta.json"
	pbkdf2Iterations = 600_000
	verifierPlain    = "cqlite-verifier-v2"
)

func validateOptions(opts *Options) error {
	switch strings.ToLower(opts.CompatibilityMode) {
	case "", "sqlite":
	default:
		return fmt.Errorf("unsupported CompatibilityMode %q (only \"sqlite\")", opts.CompatibilityMode)
	}
	if opts.PageSize != 0 {
		if opts.PageSize < 512 || opts.PageSize > 65536 || opts.PageSize&(opts.PageSize-1) != 0 {
			return fmt.Errorf("PageSize %d must be a power of two between 512 and 65536", opts.PageSize)
		}
	}
	switch strings.ToLower(opts.JournalMode) {
	case "", "wal", "delete", "memory", "off", "truncate", "persist":
	default:
		return fmt.Errorf("unsupported JournalMode %q", opts.JournalMode)
	}
	switch strings.ToUpper(opts.Synchronous) {
	case "", "FULL", "NORMAL", "OFF", "EXTRA":
	default:
		return fmt.Errorf("unsupported Synchronous %q", opts.Synchronous)
	}
	switch opts.Compression {
	case "", CompressionNone, CompressionFlate:
	default:
		return fmt.Errorf("unsupported Compression %q", opts.Compression)
	}
	if len(opts.EncryptionKey) != 0 && len(opts.EncryptionKey) != 32 {
		return fmt.Errorf("EncryptionKey must be 32 bytes, got %d", len(opts.EncryptionKey))
	}
	if opts.MaxSQLBytes < 0 || opts.MaxParams < 0 || opts.MaxResultRows < 0 || opts.QueryTimeout < 0 ||
		opts.CheckpointIntervalBytes < 0 || opts.BusyTimeout < 0 {
		return errors.New("limits and timeouts must not be negative")
	}
	return nil
}

func (d *DB) pagerOptions() pager.Options {
	return pager.Options{
		Key:        d.key,
		Compress:   d.opts.Compression == CompressionFlate,
		CachePages: d.opts.CacheSize,
		NoSync:     d.syncOff(),
	}
}

func (d *DB) walOptions() wal.Options {
	return wal.Options{Key: d.key, Compress: d.opts.Compression == CompressionFlate}
}

// loadOrCreateMeta reads db.meta.json, creating it for a fresh database, and
// resolves the encryption key. It must run before the WAL/pager are opened.
// pageSizeSet reports whether the caller explicitly chose a page size.
func loadOrCreateMeta(storagePath string, opts *Options, pageSizeSet bool) (*dbMeta, []byte, error) {
	metaPath := filepath.Join(storagePath, metaFileName)
	data, err := os.ReadFile(metaPath)
	exists := err == nil
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	// A legacy database has data files but no meta; adopt it in place.
	legacy := false
	if !exists {
		for _, name := range []string{"db.wal", "db.pages"} {
			if info, err := os.Stat(filepath.Join(storagePath, name)); err == nil && info.Size() > 0 {
				legacy = true
			}
		}
	}
	var meta dbMeta
	if exists {
		if err := json.Unmarshal(data, &meta); err != nil {
			return nil, nil, fmt.Errorf("corrupt %s: %w", metaFileName, err)
		}
		if meta.FormatVersion > 2 {
			return nil, nil, fmt.Errorf("database format version %d is newer than supported version 2", meta.FormatVersion)
		}
		if pageSizeSet && opts.PageSize != meta.PageSize {
			return nil, nil, fmt.Errorf("PageSize %d does not match database page size %d", opts.PageSize, meta.PageSize)
		}
		opts.PageSize = meta.PageSize
	} else {
		if opts.PageSize == 0 {
			opts.PageSize = 4096
		}
		uuid := make([]byte, 16)
		if _, err := rand.Read(uuid); err != nil {
			return nil, nil, err
		}
		meta = dbMeta{
			FormatVersion: 2,
			Version:       Version,
			UUID:          hex.EncodeToString(uuid),
			PageSize:      opts.PageSize,
			CreatedAt:     time.Now().UTC(),
			Compressed:    opts.Compression == CompressionFlate,
		}
		if legacy && (len(opts.EncryptionKey) > 0 || opts.Passphrase != "") {
			return nil, nil, errors.New("cannot enable encryption on an existing unencrypted database in place; use Backup/Restore or VACUUM INTO a new encrypted database")
		}
	}
	// Resolve key.
	wantKey := len(opts.EncryptionKey) > 0 || opts.Passphrase != ""
	if meta.Encrypted && !wantKey {
		return nil, nil, ErrWrongKey
	}
	if !meta.Encrypted && wantKey && exists {
		return nil, nil, errors.New("database is not encrypted; refusing to open with a key")
	}
	var key []byte
	if wantKey || meta.Encrypted {
		if len(opts.EncryptionKey) == 32 {
			key = append([]byte(nil), opts.EncryptionKey...)
		} else {
			if meta.Salt == "" {
				salt := make([]byte, 16)
				if _, err := rand.Read(salt); err != nil {
					return nil, nil, err
				}
				meta.Salt = base64.StdEncoding.EncodeToString(salt)
				meta.Iterations = pbkdf2Iterations
			}
			salt, err := base64.StdEncoding.DecodeString(meta.Salt)
			if err != nil {
				return nil, nil, fmt.Errorf("corrupt salt in %s", metaFileName)
			}
			iter := meta.Iterations
			if iter == 0 {
				iter = pbkdf2Iterations
			}
			key, err = pbkdf2.Key(sha256.New, opts.Passphrase, salt, iter, 32)
			if err != nil {
				return nil, nil, err
			}
		}
		if meta.Verifier == "" {
			verifier, err := sealVerifier(key)
			if err != nil {
				return nil, nil, err
			}
			meta.Verifier = verifier
			meta.Encrypted = true
		} else if err := checkVerifier(key, meta.Verifier); err != nil {
			return nil, nil, ErrWrongKey
		}
	}
	if !exists && !opts.ReadOnly {
		encoded, err := json.MarshalIndent(meta, "", "  ")
		if err != nil {
			return nil, nil, err
		}
		if err := writeFileSynced(metaPath, encoded, 0o600); err != nil {
			return nil, nil, err
		}
		if err := syncDir(storagePath); err != nil {
			return nil, nil, err
		}
	}
	return &meta, key, nil
}

func sealVerifier(key []byte) (string, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(gcm.Seal(nonce, nonce, []byte(verifierPlain), nil)), nil
}

func checkVerifier(key []byte, encoded string) error {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}
	if len(raw) < gcm.NonceSize() {
		return errors.New("verifier too short")
	}
	plain, err := gcm.Open(nil, raw[:gcm.NonceSize()], raw[gcm.NonceSize():], nil)
	if err != nil {
		return err
	}
	if string(plain) != verifierPlain {
		return errors.New("verifier mismatch")
	}
	return nil
}

// Rekey rotates the encryption key/passphrase of an open encrypted database
// by checkpointing, rewriting the verifier and requiring the new key on the
// next Open. Note: payloads are re-encrypted at the next checkpoint/WAL
// truncation cycle; Rekey forces a full checkpoint and WAL truncation so all
// live data is rewritten under the new key before it returns.
func (d *DB) Rekey(newKey []byte, newPassphrase string) error {
	if d.opts.ReadOnly {
		return ErrReadOnly
	}
	if len(newKey) != 0 && len(newKey) != 32 {
		return fmt.Errorf("new key must be 32 bytes")
	}
	if len(newKey) == 0 && newPassphrase == "" {
		return errors.New("provide a new key or passphrase")
	}
	// Flush everything under the old key first so the WAL can be truncated
	// and the retained previous segment dropped; then swap handles to the
	// new key and rewrite every page. Take a Backup before Rekey: a crash
	// mid-rekey can leave pages under the new key with the old verifier.
	if err := d.Checkpoint(context.Background()); err != nil {
		return err
	}
	d.mu.Lock()
	oldKey := d.key
	if len(newKey) == 32 {
		d.key = append([]byte(nil), newKey...)
		d.meta.Salt = ""
		d.meta.Iterations = 0
	} else {
		salt := make([]byte, 16)
		if _, err := rand.Read(salt); err != nil {
			d.mu.Unlock()
			return err
		}
		d.meta.Salt = base64.StdEncoding.EncodeToString(salt)
		d.meta.Iterations = pbkdf2Iterations
		key, err := pbkdf2.Key(sha256.New, newPassphrase, salt, pbkdf2Iterations, 32)
		if err != nil {
			d.mu.Unlock()
			return err
		}
		d.key = key
	}
	verifier, err := sealVerifier(d.key)
	if err != nil {
		d.key = oldKey
		d.mu.Unlock()
		return err
	}
	d.meta.Verifier = verifier
	d.meta.Encrypted = true
	d.dirtyTables = nil // force full rewrite
	d.retireDataFile()  // a new one is written under the new key
	// Swap WAL/pager handles so every transform uses the new key, and drop
	// the retained previous WAL segment (encrypted under the old key; the
	// checkpoint above makes it redundant).
	if d.wal != nil {
		_ = d.wal.Close()
	}
	if d.pager != nil {
		_ = d.pager.Close()
	}
	_ = os.Remove(d.prevWALPath())
	newWAL, err := wal.OpenWithOptions(filepath.Join(d.path, "db.wal"), d.walOptions())
	if err != nil {
		d.mu.Unlock()
		return err
	}
	d.wal = newWAL
	metaPagerOpts := d.pagerOptions()
	metaPagerOpts.CachePages = 0
	newPager, err := pager.OpenWithOptions(filepath.Join(d.path, "db.pages"), d.opts.PageSize, metaPagerOpts)
	if err != nil {
		d.mu.Unlock()
		return err
	}
	d.pager = newPager
	d.mu.Unlock()
	if err := d.Checkpoint(context.Background()); err != nil {
		return err
	}
	_ = os.Remove(d.prevWALPath())
	// A database that was unencrypted until now may have saved index files.
	// (Its spill file, if any, stays in the clear until the handle is closed.)
	if err := d.removeSidecars(); err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(d.meta, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileSynced(filepath.Join(d.path, metaFileName), encoded, 0o600); err != nil {
		return err
	}
	return syncDir(d.path)
}
