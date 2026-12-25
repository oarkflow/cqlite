package platform

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// loadOrCreateKey reads the 32-byte AES key from path, creating it with
// 0600 permissions if absent. The file holds either 32 raw bytes or 64 hex
// characters.
func loadOrCreateKey(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err == nil {
		key, derr := decodeKey(data)
		if derr != nil {
			return nil, fmt.Errorf("platform: bad key file %s: %w", path, derr)
		}
		// Tighten permissions if someone loosened them.
		if st, serr := os.Stat(path); serr == nil && st.Mode().Perm()&0o077 != 0 {
			_ = os.Chmod(path, 0o600)
		}
		return key, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) { // lost a race: read the winner's key
			return loadOrCreateKey(path)
		}
		return nil, err
	}
	if _, err := f.Write(key); err != nil {
		f.Close()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	return key, nil
}

func decodeKey(data []byte) ([]byte, error) {
	if len(data) == 32 {
		return append([]byte(nil), data...), nil
	}
	s := strings.TrimSpace(string(data))
	if len(s) == 64 {
		return hex.DecodeString(s)
	}
	return nil, fmt.Errorf("want 32 raw bytes or 64 hex chars, got %d bytes", len(data))
}

func (p *Platform) gcm() (cipher.AEAD, error) {
	block, err := aes.NewCipher(p.key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// secretAAD binds a ciphertext to its name+version so rows cannot be
// swapped between secrets or versions without detection.
func secretAAD(name string, version int) []byte {
	return []byte(name + "\x00" + strconv.Itoa(version))
}

// SecretSet encrypts val as a new version of name and returns the version
// number (starting at 1, monotonically increasing).
func (p *Platform) SecretSet(ctx context.Context, name string, val []byte) (int, error) {
	if err := checkName("secret name", name); err != nil {
		return 0, err
	}
	if err := checkSize(val); err != nil {
		return 0, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	row, err := p.queryOne(ctx,
		`SELECT MAX(version) FROM platform_secrets WHERE name = ?`, name)
	if err != nil {
		return 0, err
	}
	version := 1
	if row != nil && row[0] != nil {
		version = int(asInt64(row[0])) + 1
	}
	g, err := p.gcm()
	if err != nil {
		return 0, err
	}
	nonce := make([]byte, g.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return 0, err
	}
	sealed := g.Seal(nonce, nonce, val, secretAAD(name, version))
	_, err = p.db.Exec(ctx,
		`INSERT INTO platform_secrets (name, version, cipher, created_at) VALUES (?, ?, ?, ?)`,
		name, int64(version), sealed, time.Now().UnixNano())
	if err != nil {
		return 0, err
	}
	return version, nil
}

// SecretGet decrypts version of name (version 0 = latest). ErrNotFound if
// absent. A wrong key or tampered ciphertext returns an authentication
// error, never plaintext.
func (p *Platform) SecretGet(ctx context.Context, name string, version int) ([]byte, error) {
	var row []any
	var err error
	if version == 0 {
		row, err = p.queryOne(ctx,
			`SELECT version, cipher FROM platform_secrets WHERE name = ?
			 ORDER BY version DESC LIMIT 1`, name)
	} else {
		row, err = p.queryOne(ctx,
			`SELECT version, cipher FROM platform_secrets WHERE name = ? AND version = ?`,
			name, int64(version))
	}
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, ErrNotFound
	}
	version = int(asInt64(row[0]))
	sealed := asBytes(row[1])
	g, err := p.gcm()
	if err != nil {
		return nil, err
	}
	if len(sealed) < g.NonceSize() {
		return nil, errors.New("platform: secret ciphertext too short")
	}
	nonce, ct := sealed[:g.NonceSize()], sealed[g.NonceSize():]
	plain, err := g.Open(nil, nonce, ct, secretAAD(name, version))
	if err != nil {
		return nil, fmt.Errorf("platform: secret %q v%d: decrypt failed (wrong key or tampered): %w", name, version, err)
	}
	return plain, nil
}
