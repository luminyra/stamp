package stamp

import (
	"crypto/sha256"
	"encoding/binary"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"unicode"
	"unicode/utf8"
)

// MaxKeyLength is the largest length in bytes of a scope and of a key.
const MaxKeyLength = 255

// Request identifies a call that must take effect once. Every field is
// required.
type Request struct {
	// Scope separates callers: the same key in two scopes names two
	// unrelated calls. Use the authenticated tenant, account or user, never
	// a value that the caller can choose, or one caller could read the
	// results of another by presenting its key.
	Scope string
	// Key is the idempotency key, which the caller makes once for each
	// intended call and sends again with every retry.
	Key string
	// Fingerprint identifies the parameters of the call. The same key with
	// another fingerprint fails with [ErrMismatch].
	Fingerprint Fingerprint
}

func (r Request) validate() error {
	if err := checkName("scope", r.Scope); err != nil {
		return err
	}
	if err := checkName("key", r.Key); err != nil {
		return err
	}
	if r.Fingerprint == (Fingerprint{}) {
		return invalid("missing fingerprint")
	}
	return nil
}

func checkName(what, s string) error {
	switch {
	case s == "":
		return invalid("empty %s", what)
	case len(s) > MaxKeyLength:
		return invalid("%s of %d bytes, more than %d", what, len(s), MaxKeyLength)
	case !utf8.ValidString(s):
		return invalid("%s is not UTF-8", what)
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return invalid("%s has a control character", what)
		}
	}
	return nil
}

// Fingerprint is a SHA-256 digest of a call's parameters. The zero value is
// not a valid fingerprint.
type Fingerprint [sha256.Size]byte

// FingerprintOf returns the fingerprint of a call of operation with params,
// from the JSON encoding of params. Name the operation so that one key
// cannot stand for two different operations.
//
// Only what the JSON shows is covered: leave out unexported fields, and
// fields tagged "-", only if they do not matter. Changing the JSON form of
// params between two versions of a program makes retries that span the
// upgrade fail with [ErrMismatch]; add fields with omitzero to avoid that.
// Leave out what differs between retries of one call, such as the time.
func FingerprintOf(operation string, params any) (Fingerprint, error) {
	// Invalid UTF-8 must fail: replacing it would give different parameters
	// the same fingerprint.
	b, err := json.Marshal(params, jsonv1.DefaultOptionsV1(), jsontext.AllowInvalidUTF8(false))
	if err != nil {
		return Fingerprint{}, fmt.Errorf("stamp: fingerprint: %w", err)
	}
	return FingerprintBytes([]byte(operation), b), nil
}

// FingerprintBytes returns the fingerprint of parts, such as the name of an
// operation and its encoded parameters. The boundaries of the parts count:
// ("ab", "c") and ("a", "bc") differ.
func FingerprintBytes(parts ...[]byte) Fingerprint {
	h := sha256.New()
	var size [8]byte
	for _, p := range parts {
		binary.BigEndian.PutUint64(size[:], uint64(len(p)))
		h.Write(size[:])
		h.Write(p)
	}
	return Fingerprint(h.Sum(nil))
}
