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
	"runtime"
	"sync"
)

// Journal and WAL share a local, owner-only key. A missing key must never
// silently replace an existing identity or discard an unconfirmed intent.
var stateKeyMu sync.Mutex

func stateCipher(path string, create bool) (cipher.AEAD, error) {
	stateKeyMu.Lock()
	defer stateKeyMu.Unlock()
	file := filepath.Join(filepath.Dir(path), ".nft-state.key")
	info, err := os.Lstat(file)
	var key []byte
	if err == nil {
		if !info.Mode().IsRegular() {
			return nil, errors.New("invalid state key path")
		}
		f, openErr := os.Open(file)
		if openErr != nil {
			return nil, openErr
		}
		defer f.Close()
		actual, statErr := f.Stat()
		if statErr != nil || !actual.Mode().IsRegular() || !os.SameFile(info, actual) {
			return nil, errors.New("state key file changed during open")
		}
		if runtime.GOOS != "windows" && actual.Mode().Perm()&0077 != 0 {
			return nil, errors.New("state key must be readable only by its owner (chmod 600 .nft-state.key)")
		}
		if actual.Size() != 32 {
			return nil, errors.New("invalid state key length")
		}
		key = make([]byte, 32)
		if _, err = io.ReadFull(f, key); err != nil {
			return nil, err
		}
	}
	if errors.Is(err, os.ErrNotExist) && create {
		key = make([]byte, 32)
		if _, err = rand.Read(key); err != nil {
			return nil, err
		}
		f, createErr := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if createErr != nil {
			return nil, createErr
		}
		if _, err = f.Write(key); err == nil {
			err = f.Sync()
		}
		closeErr := f.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if err = syncStateDir(filepath.Dir(file)); err != nil {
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
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	if _, ok := fields["sealedNftV1"]; !ok {
		return raw, nil
	}
	if len(fields) != 1 {
		return nil, errors.New("ambiguous protected record")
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
