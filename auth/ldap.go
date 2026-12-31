package auth

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

// LDAP checks a password by binding to a directory as the user (RFC 4511
// simple bind). It does nothing else: no search, no groups.
type LDAP struct {
	Addr string // host:port
	// UserDN has one %s, replaced by the escaped user name,
	// e.g. "uid=%s,ou=people,dc=example,dc=org".
	UserDN string
	TLS    *tls.Config // required unless Addr is this machine
}

// escapeDN escapes a value put into a distinguished name (RFC 4514).
func escapeDN(s string) string {
	var b strings.Builder
	for i := range len(s) {
		c := s[i]
		switch {
		case c == 0:
			b.WriteString(`\00`)
		case strings.IndexByte(`"+,;<>\=`, c) >= 0,
			c == '#' && i == 0, c == ' ' && (i == 0 || i == len(s)-1):
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

func ber(tag byte, body []byte) []byte {
	out := []byte{tag}
	if n := len(body); n < 128 {
		out = append(out, byte(n))
	} else {
		out = append(out, 0x82, byte(n>>8), byte(n))
	}
	return append(out, body...)
}

func readBER(b []byte) (tag byte, body, rest []byte, err error) {
	bad := errors.New("auth: ldap: malformed answer")
	if len(b) < 2 {
		return 0, nil, nil, bad
	}
	tag, n, at := b[0], int(b[1]), 2
	if n >= 128 {
		k := n & 127
		if k == 0 || k > 3 || len(b) < 2+k {
			return 0, nil, nil, bad
		}
		n = 0
		for _, c := range b[2 : 2+k] {
			n = n<<8 | int(c)
		}
		at += k
	}
	if len(b) < at+n {
		return 0, nil, nil, bad
	}
	return tag, b[at : at+n], b[at+n:], nil
}

// Bind returns nil if the directory accepts the password, ErrUnauthenticated
// if it rejects it.
func (l *LDAP) Bind(ctx context.Context, user, password string) error {
	// A simple bind with an empty password succeeds anonymously on many
	// servers; it must never count as a login.
	if user == "" || password == "" || len(user) > 256 || len(password) > 1024 {
		return ErrUnauthenticated
	}
	host, _, err := net.SplitHostPort(l.Addr)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if l.TLS == nil && host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return errors.New("auth: ldap: TLS is required to send a password over the network")
	}
	if strings.Count(l.UserDN, "%s") != 1 {
		return errors.New("auth: ldap: UserDN needs one %s")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var conn net.Conn
	if l.TLS != nil {
		conn, err = (&tls.Dialer{Config: l.TLS}).DialContext(ctx, "tcp", l.Addr)
	} else {
		conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", l.Addr)
	}
	if err != nil {
		return fmt.Errorf("auth: ldap: %w", err)
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	conn.SetDeadline(deadline)
	dn := strings.Replace(l.UserDN, "%s", escapeDN(user), 1)
	bind := ber(0x60, append(append(ber(0x02, []byte{3}), ber(0x04, []byte(dn))...), ber(0x80, []byte(password))...))
	if _, err := conn.Write(ber(0x30, append(ber(0x02, []byte{1}), bind...))); err != nil {
		return fmt.Errorf("auth: ldap: %w", err)
	}
	buf := make([]byte, 0, 512)
	for {
		if _, body, _, err := readBER(buf); err == nil {
			_, _, rest, err := readBER(body) // message id
			if err != nil {
				return err
			}
			tag, response, _, err := readBER(rest)
			if err != nil || tag != 0x61 {
				return errors.New("auth: ldap: not a bind response")
			}
			tag, code, _, err := readBER(response)
			if err != nil || tag != 0x0a || len(code) != 1 {
				return errors.New("auth: ldap: malformed answer")
			}
			switch code[0] {
			case 0:
				return nil
			case 49: // invalidCredentials
				return ErrUnauthenticated
			}
			return fmt.Errorf("auth: ldap: result code %d", code[0])
		}
		if len(buf) >= 16<<10 {
			return errors.New("auth: ldap: answer too long")
		}
		chunk := make([]byte, 512)
		n, err := conn.Read(chunk)
		buf = append(buf, chunk[:n]...)
		if err != nil && n == 0 {
			return fmt.Errorf("auth: ldap: %w", errors.Join(err, io.ErrUnexpectedEOF))
		}
	}
}
