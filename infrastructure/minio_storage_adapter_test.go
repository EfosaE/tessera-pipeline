package infrastructure

import (
	"errors"
	"testing"

	"github.com/EfosaE/tessera-pipeline/domain/domainerrors"
)

func TestParseMinIOEndpoint(t *testing.T) {
	for _, tc := range []struct {
		endpoint string
		address  string
		secure   bool
	}{
		{endpoint: "http://localhost:9000", address: "localhost:9000"},
		{endpoint: "http://localhost:9000/", address: "localhost:9000"},
		{endpoint: "https://objects.example.com/", address: "objects.example.com", secure: true},
	} {
		address, secure, err := parseMinIOEndpoint(tc.endpoint)
		if err != nil {
			t.Errorf("parseMinIOEndpoint(%q) error = %v", tc.endpoint, err)
			continue
		}
		if address != tc.address || secure != tc.secure {
			t.Errorf("parseMinIOEndpoint(%q) = (%q, %v), want (%q, %v)", tc.endpoint, address, secure, tc.address, tc.secure)
		}
	}
	for _, endpoint := range []string{"localhost:9000", "ftp://localhost:9000", "http://localhost:9000/api", "http://localhost:9000/?region=x"} {
		if _, _, err := parseMinIOEndpoint(endpoint); err == nil {
			t.Errorf("parseMinIOEndpoint(%q) error = nil, want validation error", endpoint)
		}
	}
}

func TestValidateKey(t *testing.T) {
	for _, key := range []string{"datasets/id/raw/file.jsonl", "uploads/id/metadata.json"} {
		if err := validateKey(key); err != nil {
			t.Errorf("validateKey(%q) error = %v", key, err)
		}
	}
	for _, key := range []string{"", "/absolute/key", "../escape", "uploads\\id\\raw", "a//b", "a/./b", "a/../b"} {
		if err := validateKey(key); !errors.Is(err, domainerrors.ErrInvalidInput) {
			t.Errorf("validateKey(%q) error = %v, want invalid input", key, err)
		}
	}
}
