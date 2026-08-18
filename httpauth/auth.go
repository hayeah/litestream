// Package httpauth holds the authentication mode contract shared by the
// HTTP feed server (httpfeed) and the HTTP replica client (httpreplica).
//
// A mode is always explicit: an empty mode is a configuration error, never a
// default. "none" is a deliberate, visible statement that the transport
// (e.g. a private, authenticated network) is the entire boundary.
package httpauth

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
)

// Mode selects the application-layer authentication for the HTTP feed.
type Mode string

const (
	// ModeNone uses no application credential.
	ModeNone Mode = "none"
	// ModeBearer requires "Authorization: Bearer <token>" on every request.
	ModeBearer Mode = "bearer"
)

// ValidateMode requires an explicitly chosen mode.
func ValidateMode(m Mode) error {
	switch m {
	case ModeNone, ModeBearer:
		return nil
	case "":
		return fmt.Errorf("auth mode required: specify %q or %q explicitly", ModeNone, ModeBearer)
	default:
		return fmt.Errorf("invalid auth mode %q: must be %q or %q", m, ModeNone, ModeBearer)
	}
}

// Verifier checks bearer tokens against a set of SHA-256 digests.
type Verifier struct {
	digests [][]byte // raw 32-byte digests
}

type digestFile struct {
	Digests []string `json:"digests"`
}

// LoadDigests reads a digest file: {"digests": ["<sha256 hex>", ...]}.
func LoadDigests(path string) (*Verifier, error) {
	buf, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read token digest file: %w", err)
	}

	var df digestFile
	if err := json.Unmarshal(buf, &df); err != nil {
		return nil, fmt.Errorf("parse token digest file: %w", err)
	}
	if len(df.Digests) == 0 {
		return nil, fmt.Errorf("token digest file contains no digests")
	}

	v := &Verifier{digests: make([][]byte, 0, len(df.Digests))}
	for i, s := range df.Digests {
		d, err := hex.DecodeString(s)
		if err != nil || len(d) != sha256.Size {
			return nil, fmt.Errorf("token digest %d is not a sha256 hex digest", i)
		}
		v.digests = append(v.digests, d)
	}
	return v, nil
}

// VerifyToken reports whether the raw bearer token matches any digest.
// Every digest is compared in constant time regardless of early matches.
func (v *Verifier) VerifyToken(token string) bool {
	sum := sha256.Sum256([]byte(token))
	match := 0
	for _, d := range v.digests {
		match |= subtle.ConstantTimeCompare(sum[:], d)
	}
	return match == 1
}
