package httpauth

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestValidateMode(t *testing.T) {
	if err := ValidateMode(ModeNone); err != nil {
		t.Fatal(err)
	}
	if err := ValidateMode(ModeBearer); err != nil {
		t.Fatal(err)
	}
	if err := ValidateMode(""); err == nil {
		t.Fatal("expected error for empty mode")
	}
	if err := ValidateMode("basic"); err == nil {
		t.Fatal("expected error for unknown mode")
	}
}

func writeDigestFile(t *testing.T, tokens ...string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "digests.json")
	s := `{"digests": [`
	for i, tok := range tokens {
		sum := sha256.Sum256([]byte(tok))
		if i > 0 {
			s += ","
		}
		s += fmt.Sprintf("%q", hex.EncodeToString(sum[:]))
	}
	s += `]}`
	if err := os.WriteFile(path, []byte(s), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestVerifier(t *testing.T) {
	v, err := LoadDigests(writeDigestFile(t, "alpha", "beta"))
	if err != nil {
		t.Fatal(err)
	}
	if !v.VerifyToken("alpha") || !v.VerifyToken("beta") {
		t.Fatal("expected known tokens to verify")
	}
	if v.VerifyToken("gamma") || v.VerifyToken("") {
		t.Fatal("expected unknown tokens to fail")
	}
}

func TestLoadDigestsRejectsBadFiles(t *testing.T) {
	dir := t.TempDir()
	for name, content := range map[string]string{
		"empty.json":   `{"digests": []}`,
		"badhex.json":  `{"digests": ["zz"]}`,
		"badjson.json": `{digests}`,
		"short.json":   `{"digests": ["abcd"]}`,
	} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadDigests(path); err == nil {
			t.Fatalf("%s: expected error", name)
		}
	}
	if _, err := LoadDigests(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("expected error for missing file")
	}
}
