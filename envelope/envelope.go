// Package envelope holds evidence: a payload sealed with its digest, and a
// custody ledger of everyone who handled it, each entry chained to the one
// before. An export is signed, so that any change to it, to payload or ledger,
// is refused on import.
package envelope

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/oarkflow/cqlite/keys"
)

var (
	ErrTampered = errors.New("envelope: the envelope has been altered")
	ErrLocked   = errors.New("envelope: not to be opened yet")
)

// Entry is one link of the custody ledger.
type Entry struct {
	Actor  string    `json:"actor"`
	Action string    `json:"action"` // created, opened, transferred, ...
	Note   string    `json:"note,omitempty"`
	At     time.Time `json:"at"`
	Prev   []byte    `json:"prev,omitempty"`
	Hash   []byte    `json:"hash"`
}

// Envelope is a sealed payload and its history.
type Envelope struct {
	ID     string `json:"id"`
	Label  string `json:"label"`
	Digest []byte `json:"digest"` // SHA-256 of the payload
	Sealed []byte `json:"sealed"`
	// UnlockAfter keeps Open from answering before this moment. It is a rule
	// this package enforces by the machine's clock, not cryptography.
	UnlockAfter time.Time `json:"unlock_after,omitzero"`
	Ledger      []Entry   `json:"ledger"`
}

func (e *Envelope) context() []byte {
	return fmt.Appendf(nil, "envelope\x00%s\x00%x\x00%d", e.ID, e.Digest, e.UnlockAfter.UnixNano())
}

func entryHash(id string, en Entry) []byte {
	en.Hash = nil
	raw, _ := json.Marshal(en)
	sum := sha256.Sum256(append([]byte(id+"\x00"), raw...))
	return sum[:]
}

// Record adds a custody entry.
func (e *Envelope) Record(actor, action, note string) error {
	if actor == "" || action == "" {
		return errors.New("envelope: custody needs an actor and an action")
	}
	en := Entry{Actor: actor, Action: action, Note: note, At: time.Now().UTC().Round(0)}
	if n := len(e.Ledger); n > 0 {
		en.Prev = e.Ledger[n-1].Hash
	}
	en.Hash = entryHash(e.ID, en)
	e.Ledger = append(e.Ledger, en)
	return nil
}

// Verify checks the custody chain.
func (e *Envelope) Verify() error {
	var prev []byte
	for i, en := range e.Ledger {
		if !slices.Equal(en.Prev, prev) || !slices.Equal(en.Hash, entryHash(e.ID, en)) {
			return fmt.Errorf("%w: custody entry %d", ErrTampered, i)
		}
		prev = en.Hash
	}
	if len(e.Ledger) == 0 {
		return fmt.Errorf("%w: no custody ledger", ErrTampered)
	}
	return nil
}

// Seal puts payload into a new envelope under the ring's key of that name.
func Seal(ring *keys.Ring, key, actor, label string, payload []byte, unlockAfter time.Time) (*Envelope, error) {
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	digest := sha256.Sum256(payload)
	e := &Envelope{ID: hex.EncodeToString(id), Label: label, Digest: digest[:], UnlockAfter: unlockAfter.UTC().Round(0)}
	if unlockAfter.IsZero() {
		e.UnlockAfter = time.Time{}
	}
	var err error
	if e.Sealed, err = ring.Seal(key, payload, e.context()); err != nil {
		return nil, err
	}
	return e, e.Record(actor, "created", label)
}

// Open returns the payload and records who took it. The caller saves the
// envelope again to keep the record.
func (e *Envelope) Open(ring *keys.Ring, key, actor, reason string) ([]byte, error) {
	if err := e.Verify(); err != nil {
		return nil, err
	}
	if time.Now().Before(e.UnlockAfter) {
		return nil, fmt.Errorf("%w: until %s", ErrLocked, e.UnlockAfter.Format(time.RFC3339))
	}
	payload, err := ring.Unseal(key, e.Sealed, e.context())
	if errors.Is(err, keys.ErrCorrupt) {
		return nil, ErrTampered
	}
	if err != nil {
		return nil, err
	}
	if sum := sha256.Sum256(payload); !slices.Equal(sum[:], e.Digest) {
		return nil, ErrTampered
	}
	return payload, e.Record(actor, "opened", reason)
}

type signed struct {
	Envelopes json.RawMessage `json:"envelopes"`
	Signature []byte          `json:"signature"`
}

// Export signs one or more envelopes into a bundle.
func Export(private ed25519.PrivateKey, envelopes ...*Envelope) ([]byte, error) {
	if len(private) != ed25519.PrivateKeySize || len(envelopes) == 0 {
		return nil, errors.New("envelope: export needs a signing key and envelopes")
	}
	for _, e := range envelopes {
		if err := e.Verify(); err != nil {
			return nil, err
		}
	}
	body, err := json.Marshal(envelopes)
	if err != nil {
		return nil, err
	}
	return json.Marshal(signed{Envelopes: body, Signature: ed25519.Sign(private, body)})
}

// Import accepts a bundle only if it carries the signature of the expected key
// and every custody chain holds.
func Import(public ed25519.PublicKey, bundle []byte) ([]*Envelope, error) {
	var s signed
	if len(public) != ed25519.PublicKeySize || json.Unmarshal(bundle, &s) != nil ||
		!ed25519.Verify(public, s.Envelopes, s.Signature) {
		return nil, fmt.Errorf("%w: signature", ErrTampered)
	}
	var out []*Envelope
	if err := json.Unmarshal(s.Envelopes, &out); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrTampered, err)
	}
	for _, e := range out {
		if err := e.Verify(); err != nil {
			return nil, err
		}
	}
	return out, nil
}
