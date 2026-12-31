package keys

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
)

// Provider supplies the master key. A function that asks a KMS or an HSM is a
// Provider; so are FromEnv and FromFile.
type Provider func() ([]byte, error)

func decodeKey(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	for _, decode := range []func(string) ([]byte, error){hex.DecodeString, base64.StdEncoding.DecodeString} {
		if k, err := decode(s); err == nil && len(k) == 32 {
			return k, nil
		}
	}
	return nil, errors.New("keys: a master key is 32 bytes in hex or base64")
}

// FromEnv reads the key from an environment variable.
func FromEnv(name string) Provider {
	return func() ([]byte, error) {
		v := os.Getenv(name)
		if v == "" {
			return nil, fmt.Errorf("keys: %s is not set", name)
		}
		return decodeKey(v)
	}
}

// FromFile reads the key from a file only its owner can read.
func FromFile(path string) Provider {
	return func() ([]byte, error) {
		info, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		if info.Mode().Perm()&0o077 != 0 && !windows {
			return nil, fmt.Errorf("keys: %s is readable by others (mode %v)", path, info.Mode().Perm())
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		return decodeKey(string(raw))
	}
}
