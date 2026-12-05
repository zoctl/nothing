package server

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
)

// sealer encrypts variable items before they reach the log, with a key
// derived from the cluster token. A new token means writing the variables
// again.
type sealer struct{ aead cipher.AEAD }

func newSealer(token string) *sealer {
	key := sha256.Sum256([]byte("nothing variables\x00" + token))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		panic(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		panic(err)
	}
	return &sealer{aead: aead}
}

func (s *sealer) seal(path string, items map[string]string) ([]byte, error) {
	plain, err := json.Marshal(items)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, s.aead.NonceSize())
	rand.Read(nonce)
	return s.aead.Seal(nonce, nonce, plain, []byte(path)), nil
}

func (s *sealer) open(path string, sealed []byte) (map[string]string, error) {
	n := s.aead.NonceSize()
	if len(sealed) < n {
		return nil, errors.New("variable too short")
	}
	plain, err := s.aead.Open(nil, sealed[:n], sealed[n:], []byte(path))
	if err != nil {
		return nil, errors.New("variable doesn't open with this cluster's token")
	}
	var items map[string]string
	return items, json.Unmarshal(plain, &items)
}
