package platform

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/kv"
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

func newAEAD(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// secretAAD binds a ciphertext to its name+version so records cannot be
// swapped between secrets or versions without detection.
func secretAAD(name string, version int) []byte {
	return []byte(name + "\x00" + strconv.Itoa(version))
}

// Secrets have a store of their own, so that nothing serving the KV can read,
// replace or flush them. A record is the version then nonce and ciphertext;
// latestKey holds a copy of the newest so that reading it is one lookup.
func latestKey(name string) string { return "l" + name }

func versionPrefix(name string) string {
	return "v" + string(binary.AppendUvarint(nil, uint64(len(name)))) + name
}

func versionKey(name string, version int) string {
	return versionPrefix(name) + string(binary.BigEndian.AppendUint64(nil, uint64(version)))
}

func recordVersion(rec []byte) (int, []byte, error) {
	if len(rec) < 8 {
		return 0, nil, errors.New("platform: corrupt secret record")
	}
	return int(binary.BigEndian.Uint64(rec)), rec[8:], nil
}

// putSecret stores one version, and makes it the latest if it is the newest.
func putSecret(t *kv.Tx, name string, version int, sealed []byte) error {
	rec := append(binary.BigEndian.AppendUint64(nil, uint64(version)), sealed...)
	if err := t.Set(versionKey(name, version), rec); err != nil {
		return err
	}
	old, err := t.Get(latestKey(name))
	if err == nil {
		if latest, _, err := recordVersion(old); err != nil || latest > version {
			return err
		}
	} else if !errors.Is(err, kv.ErrNotFound) {
		return err
	}
	return t.Set(latestKey(name), rec)
}

// SecretEvent is one use of a secret. It never carries the value.
type SecretEvent struct {
	Action  string // set, get, delete
	Name    string
	Version int
	Actor   string // the principal in the context, if any
	Failed  bool
	At      time.Time
}

// OnSecretAccess is told of every use of a secret, failed ones included, so it
// can be written to an audit log. Set it before serving.
func (p *Platform) OnSecretAccess(fn func(SecretEvent)) { p.secretEvent = fn }

func (p *Platform) secretUsed(ctx context.Context, action, name string, version int, err error) {
	if p.secretEvent == nil {
		return
	}
	who, _ := auth.FromContext(ctx)
	p.secretEvent(SecretEvent{Action: action, Name: name, Version: version, Actor: who.ID, Failed: err != nil, At: time.Now().UTC()})
}

// SecretSet encrypts val as a new version of name and returns the version
// number (starting at 1, monotonically increasing).
func (p *Platform) SecretSet(ctx context.Context, name string, val []byte) (version int, err error) {
	defer func() { p.secretUsed(ctx, "set", name, version, err) }()
	if err := checkName("secret name", name); err != nil {
		return 0, err
	}
	if err := checkSize(val); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	version = 1
	err = p.secrets.Update([]string{latestKey(name)}, func(t *kv.Tx) error {
		rec, err := t.Get(latestKey(name))
		switch {
		case errors.Is(err, kv.ErrNotFound):
		case err != nil:
			return err
		default:
			latest, _, err := recordVersion(rec)
			if err != nil {
				return err
			}
			version = latest + 1
		}
		nonce := make([]byte, p.aead.NonceSize(), p.aead.NonceSize()+len(val)+p.aead.Overhead())
		if _, err := rand.Read(nonce); err != nil {
			return err
		}
		return putSecret(t, name, version, p.aead.Seal(nonce, nonce, val, secretAAD(name, version)))
	})
	if err != nil {
		return 0, err
	}
	return version, nil
}

// SecretGet decrypts version of name (version 0 = latest). ErrNotFound if
// absent. A wrong key or tampered ciphertext returns an authentication
// error, never plaintext.
func (p *Platform) SecretGet(ctx context.Context, name string, version int) (out []byte, err error) {
	defer func() { p.secretUsed(ctx, "get", name, version, err) }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := latestKey(name)
	if version != 0 {
		key = versionKey(name, version)
	}
	rec, err := p.secrets.Get(key)
	if errors.Is(err, kv.ErrNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	version, sealed, err := recordVersion(rec)
	if err != nil {
		return nil, err
	}
	n := p.aead.NonceSize()
	if len(sealed) < n {
		return nil, errors.New("platform: secret ciphertext too short")
	}
	plain, err := p.aead.Open(nil, sealed[:n], sealed[n:], secretAAD(name, version))
	if err != nil {
		return nil, fmt.Errorf("platform: secret %q v%d: decrypt failed (wrong key or tampered): %w", name, version, err)
	}
	return plain, nil
}

// SecretList returns the names of all secrets, in order.
func (p *Platform) SecretList(ctx context.Context) ([]string, error) {
	var names []string
	err := p.secrets.Scan(latestKey(""), "", func(k string, _ []byte) bool {
		names = append(names, k[1:])
		return ctx.Err() == nil
	})
	return names, errors.Join(err, ctx.Err())
}

// SecretVersions returns the stored version numbers of name, oldest first.
func (p *Platform) SecretVersions(ctx context.Context, name string) ([]int, error) {
	prefix := versionPrefix(name)
	var versions []int
	err := p.secrets.Scan(prefix, "", func(k string, _ []byte) bool {
		versions = append(versions, int(binary.BigEndian.Uint64([]byte(k[len(prefix):]))))
		return ctx.Err() == nil
	})
	if err == nil && len(versions) == 0 {
		err = ErrNotFound
	}
	return versions, errors.Join(err, ctx.Err())
}

// SecretDelete removes a secret and all of its versions.
func (p *Platform) SecretDelete(ctx context.Context, name string) (err error) {
	defer func() { p.secretUsed(ctx, "delete", name, 0, err) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Writers of this secret lock latestKey, so none can add a version here.
	return p.secrets.Update([]string{latestKey(name)}, func(t *kv.Tx) error {
		found, err := t.Delete(latestKey(name))
		if err != nil {
			return err
		}
		if !found {
			return ErrNotFound
		}
		versions, err := p.SecretVersions(ctx, name)
		if err != nil {
			return err
		}
		for _, v := range versions {
			if _, err := t.Delete(versionKey(name, v)); err != nil {
				return err
			}
		}
		return nil
	})
}

// migrateSecrets moves rows of the former table into the secret store. The
// ciphertexts are copied as they are, and the table is renamed, not dropped.
func (p *Platform) migrateSecrets(ctx context.Context) error {
	rows, err := p.db.Query(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'platform_secrets'`)
	if err != nil {
		return err
	}
	if _, ok := rows.Next(); !ok {
		return nil
	}
	rows, err = p.db.Query(ctx, `SELECT name, version, cipher FROM platform_secrets`)
	if err != nil {
		return err
	}
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		name := string(asBytes(row[0]))
		if err := p.secrets.Update([]string{latestKey(name)}, func(t *kv.Tx) error {
			return putSecret(t, name, int(asInt64(row[1])), asBytes(row[2]))
		}); err != nil {
			return err
		}
	}
	_, err = p.db.Exec(ctx, `ALTER TABLE platform_secrets RENAME TO platform_secrets_migrated`)
	return err
}
