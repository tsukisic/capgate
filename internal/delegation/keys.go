package delegation

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"strings"
)

// ParsePrivateKey parses an Ed25519 private key from PKCS#8 PEM or base64-encoded
// 32-byte seed / 64-byte private key bytes. Errors never include key material.
func ParsePrivateKey(raw string) (ed25519.PrivateKey, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("empty Ed25519 private key")
	}
	if strings.HasPrefix(trimmed, "-----BEGIN ") {
		if !strings.Contains(trimmed, "\n") && strings.Contains(trimmed, `\n`) {
			trimmed = strings.ReplaceAll(trimmed, `\n`, "\n")
		}
		block, rest := pem.Decode([]byte(trimmed))
		if block == nil || strings.TrimSpace(string(rest)) != "" {
			return nil, errors.New("invalid PEM Ed25519 private key")
		}
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, errors.New("invalid PKCS#8 Ed25519 private key")
		}
		key, ok := parsed.(ed25519.PrivateKey)
		if !ok || len(key) != ed25519.PrivateKeySize {
			return nil, errors.New("private key must be Ed25519")
		}
		return key, nil
	}
	decoded, err := decodeBase64Key(trimmed)
	if err != nil {
		return nil, errors.New("invalid Ed25519 private key encoding")
	}
	switch len(decoded) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(decoded), nil
	case ed25519.PrivateKeySize:
		return ed25519.PrivateKey(decoded), nil
	default:
		return nil, errors.New("invalid Ed25519 private key length")
	}
}

// ParsePublicKey parses an Ed25519 public key from PKIX PEM or base64-encoded
// 32-byte public key bytes. Errors never include key material.
func ParsePublicKey(raw string) (ed25519.PublicKey, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("empty Ed25519 public key")
	}
	if strings.HasPrefix(trimmed, "-----BEGIN ") {
		if !strings.Contains(trimmed, "\n") && strings.Contains(trimmed, `\n`) {
			trimmed = strings.ReplaceAll(trimmed, `\n`, "\n")
		}
		block, rest := pem.Decode([]byte(trimmed))
		if block == nil || strings.TrimSpace(string(rest)) != "" {
			return nil, errors.New("invalid PEM Ed25519 public key")
		}
		parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
		if err != nil {
			return nil, errors.New("invalid PKIX Ed25519 public key")
		}
		key, ok := parsed.(ed25519.PublicKey)
		if !ok || len(key) != ed25519.PublicKeySize {
			return nil, errors.New("public key must be Ed25519")
		}
		return key, nil
	}
	decoded, err := decodeBase64Key(trimmed)
	if err != nil {
		return nil, errors.New("invalid Ed25519 public key encoding")
	}
	if len(decoded) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 public key length")
	}
	return ed25519.PublicKey(decoded), nil
}

// ParsePublicKeyMap parses a JSON object mapping key IDs to Ed25519 public keys.
func ParsePublicKeyMap(raw string) (map[string]ed25519.PublicKey, error) {
	decoder := json.NewDecoder(strings.NewReader(raw))
	var encoded map[string]string
	if err := decoder.Decode(&encoded); err != nil {
		return nil, errors.New("expected a JSON object mapping kid to Ed25519 public key")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("expected a single JSON object mapping kid to Ed25519 public key")
	}
	if encoded == nil {
		return nil, errors.New("expected a JSON object mapping kid to Ed25519 public key")
	}
	keys := make(map[string]ed25519.PublicKey, len(encoded))
	for kid, rawKey := range encoded {
		if kid == "" || strings.TrimSpace(kid) != kid {
			return nil, errors.New("delegation key ID must be non-empty without surrounding whitespace")
		}
		key, err := ParsePublicKey(rawKey)
		if err != nil {
			return nil, fmt.Errorf("kid %q: %w", kid, err)
		}
		keys[kid] = key
	}
	return keys, nil
}

func decodeBase64Key(raw string) ([]byte, error) {
	for _, enc := range []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	} {
		if decoded, err := enc.DecodeString(raw); err == nil {
			return decoded, nil
		}
	}
	return nil, errors.New("invalid base64")
}
