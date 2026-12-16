package nftforward

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Journal and WAL share a local, owner-only key. A missing key must never
// silently replace an existing identity or discard an unconfirmed intent.
var stateKeyMu sync.Mutex

func stateCipher(path string, create bool) (cipher.AEAD, error) {
	stateKeyMu.Lock()
	defer stateKeyMu.Unlock()
	file := filepath.Join(filepath.Dir(path), ".nft-state.key")
	key, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) && create {
		key = make([]byte, 32)
		if _, err = rand.Read(key); err != nil {
			return nil, err
		}
		if err = writeFileAtomicSync(file, key); err != nil {
			return nil, err
		}
	}
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

type protectedRecord struct {
	Ciphertext string `json:"sealedNftV1"`
}

func protectRecord(path string, raw []byte) ([]byte, error) {
	if !bytes.Contains(raw, []byte(`"udpEchoKey"`)) {
		return raw, nil
	}
	box, err := stateCipher(path, true)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, box.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return nil, err
	}
	data := box.Seal(nonce, nonce, raw, nil)
	return json.Marshal(protectedRecord{base64.StdEncoding.EncodeToString(data)})
}

func openRecord(path string, raw []byte) ([]byte, error) {
	if !bytes.Contains(raw, []byte(`"sealedNftV1"`)) {
		return raw, nil
	}
	var record protectedRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	box, err := stateCipher(path, false)
	if err != nil {
		return nil, err
	}
	data, err := base64.StdEncoding.DecodeString(record.Ciphertext)
	if err != nil || len(data) < box.NonceSize() {
		return nil, errors.New("invalid protected record")
	}
	return box.Open(nil, data[:box.NonceSize()], data[box.NonceSize():], nil)
}

// Upgrade legacy plaintext only after the checkpoint, WAL and token ownership
// have all been validated. Keep the exact signed JSON payload inside the seal.
func sealLegacyFiles(state string) error {
	for _, suffix := range []string{".bak", ".wal", ""} {
		path := state + suffix
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !bytes.Contains(data, []byte(`"udpEchoKey"`)) {
			continue
		}
		if suffix == ".wal" {
			var buf bytes.Buffer
			dec := json.NewDecoder(bytes.NewReader(data))
			for {
				var line json.RawMessage
				if err := dec.Decode(&line); err == io.EOF {
					break
				} else if err != nil {
					return err
				}
				sealed, err := protectRecord(path, line)
				if err != nil {
					return err
				}
				buf.Write(sealed)
				buf.WriteByte('\n')
			}
			data = buf.Bytes()
		} else {
			if !json.Valid(data) {
				return errors.New("invalid legacy nft backup")
			}
			data, err = protectRecord(path, data)
			if err != nil {
				return err
			}
		}
		if err := writeFileAtomicSync(path, data); err != nil {
			return err
		}
	}
	return nil
}
