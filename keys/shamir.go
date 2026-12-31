package keys

import (
	"crypto/rand"
	"errors"
)

// Shamir's secret sharing over GF(256): any k of n shares rebuild the secret,
// fewer tell nothing about it. Each share is its x coordinate followed by one
// byte per byte of the secret.

// mul multiplies in GF(2^8) with the AES polynomial, in constant time.
func mul(a, b byte) byte {
	var p byte
	for range 8 {
		p ^= a & -(b & 1)
		a = a<<1 ^ 0x1b&-(a>>7)
		b >>= 1
	}
	return p
}

func inverse(a byte) byte { // a^254
	r := byte(1)
	for range 254 {
		r = mul(r, a)
	}
	return r
}

// Split makes n shares of which any k rebuild secret.
func Split(secret []byte, k, n int) ([][]byte, error) {
	if k < 2 || n < k || n > 255 || len(secret) == 0 {
		return nil, errors.New("keys: need a secret and 2 <= k <= n <= 255")
	}
	shares := make([][]byte, n)
	for i := range shares {
		shares[i] = make([]byte, len(secret)+1)
		shares[i][0] = byte(i + 1)
	}
	coef := make([]byte, k-1)
	defer clear(coef)
	for j, s := range secret {
		if _, err := rand.Read(coef); err != nil {
			return nil, err
		}
		for _, sh := range shares {
			y := byte(0)
			for c := len(coef) - 1; c >= 0; c-- {
				y = mul(y, sh[0]) ^ coef[c]
			}
			sh[j+1] = mul(y, sh[0]) ^ s
		}
	}
	return shares, nil
}

// Combine rebuilds a secret from at least k of its shares. With fewer, or with
// shares of different secrets, the result is wrong without saying so: check it
// by opening what it protects.
func Combine(shares [][]byte) ([]byte, error) {
	if len(shares) < 2 {
		return nil, errors.New("keys: need at least two shares")
	}
	seen := map[byte]bool{}
	for _, s := range shares {
		if len(s) < 2 || len(s) != len(shares[0]) || s[0] == 0 || seen[s[0]] {
			return nil, errors.New("keys: shares are malformed or repeated")
		}
		seen[s[0]] = true
	}
	secret := make([]byte, len(shares[0])-1)
	for i, si := range shares {
		basis := byte(1)
		for j, sj := range shares {
			if i != j {
				basis = mul(basis, mul(sj[0], inverse(si[0]^sj[0])))
			}
		}
		for b := range secret {
			secret[b] ^= mul(si[b+1], basis)
		}
	}
	return secret, nil
}
