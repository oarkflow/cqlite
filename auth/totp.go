package auth

import (
	"crypto/hmac"
	"crypto/sha1"
	"crypto/subtle"
	"encoding/base32"
	"encoding/binary"
	"fmt"
	"net/url"
	"time"
)

// TOTPStep is the validity period of one code (RFC 6238).
const TOTPStep = 30 * time.Second

// HOTP returns the RFC 4226 code of the given number of digits (6 to 8).
func HOTP(key []byte, counter uint64, digits int) string {
	mac := hmac.New(sha1.New, key)
	var msg [8]byte
	binary.BigEndian.PutUint64(msg[:], counter)
	mac.Write(msg[:])
	sum := mac.Sum(nil)
	off := sum[len(sum)-1] & 0x0f
	n := binary.BigEndian.Uint32(sum[off:]) & 0x7fffffff
	mod := uint32(1)
	for range digits {
		mod *= 10
	}
	return fmt.Sprintf("%0*d", digits, n%mod)
}

// TOTP returns the six-digit code for a moment.
func TOTP(key []byte, at time.Time) string {
	return HOTP(key, uint64(at.Unix())/uint64(TOTPStep/time.Second), 6)
}

// VerifyTOTP accepts the code of the current step or one either side, for
// clock drift, and reports which step it was so that it can be used once.
func VerifyTOTP(key []byte, code string, at time.Time) (step uint64, ok bool) {
	now := uint64(at.Unix()) / uint64(TOTPStep/time.Second)
	for s := now - 1; s <= now+1; s++ {
		if subtle.ConstantTimeCompare([]byte(HOTP(key, s, 6)), []byte(code)) == 1 {
			return s, true
		}
	}
	return 0, false
}

var base32Raw = base32.StdEncoding.WithPadding(base32.NoPadding)

// EncodeSecret is the form in which a TOTP secret is typed by hand.
func EncodeSecret(key []byte) string { return base32Raw.EncodeToString(key) }

// TOTPURI is the otpauth URI that authenticator apps read.
func TOTPURI(issuer, account string, key []byte) string {
	q := url.Values{"secret": {EncodeSecret(key)}, "issuer": {issuer}}
	return "otpauth://totp/" + url.PathEscape(issuer+":"+account) + "?" + q.Encode()
}
