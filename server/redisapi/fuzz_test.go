package redisapi

import (
	"bufio"
	"bytes"
	"testing"
)

// FuzzReadCommand checks that no bytes from a client make the parser panic, and
// that the limits for unauthenticated clients hold.
func FuzzReadCommand(f *testing.F) {
	for _, s := range []string{"*2\r\n$4\r\nPING\r\n$1\r\na\r\n", "PING\r\n", "*-1\r\n", "*1\r\n$-1\r\n", "*1\r\n$99999999999\r\n"} {
		f.Add([]byte(s), false)
	}
	s := New(nil, Options{MaxBulk: 1 << 16})
	f.Fuzz(func(t *testing.T, in []byte, authed bool) {
		args, err := s.readCommand(bufio.NewReader(bytes.NewReader(in)), authed)
		if err == nil && !authed && len(args) > 0 && in[0] == '*' && len(args) > 16 {
			t.Fatal("limit ignored", len(args))
		}
	})
}
