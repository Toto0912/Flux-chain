// Package segment implements a single-use challenge. The wire carries only a
// random ticket ID, a nonce and a MAC. Neither peer sends a routing directive.
package segment

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"sync"
	"time"
)

const Command = 0x05
const Magic = "FCS1"
const Size = 4 + 16 + 16 + 32

var Busy = errors.New("segment capacity")
var Invalid = errors.New("invalid segment authorization")
var enc = base64.RawURLEncoding

type grant struct {
	service string
	secret  []byte
	expires time.Time
}

var mu sync.Mutex
var grants = make(map[string]grant)

func Issue(service, scope string) (string, error) {
	buf := make([]byte, 48)
	if _, err := rand.Read(buf); err != nil {
		return "", Invalid
	}
	id := string(buf[:16])
	mu.Lock()
	defer mu.Unlock()
	if len(grants) >= 256 {
		return "", Busy
	}
	grants[id] = grant{service, mac(buf[16:], []byte(scope)), time.Now().Add(15 * time.Second)}
	time.AfterFunc(15*time.Second, func() { mu.Lock(); delete(grants, id); mu.Unlock() })
	return enc.EncodeToString(buf), nil
}
func mac(key, data []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(data)
	return h.Sum(nil)
}
func Challenge(ticket, scope string) (request, want []byte, err error) {
	buf, e := enc.DecodeString(ticket)
	if e != nil || len(buf) != 48 {
		return nil, nil, Invalid
	}
	secret := mac(buf[16:], []byte(scope))
	data := make([]byte, 36)
	copy(data, Magic)
	copy(data[4:], buf[:16])
	if _, e = rand.Read(data[20:]); e != nil {
		return nil, nil, Invalid
	}
	request = append(data, mac(secret, data)...)
	return request, mac(secret, request), nil
}
func Answer(service string, request []byte) []byte {
	if len(request) != Size || string(request[:4]) != Magic {
		return nil
	}
	id := string(request[4:20])
	mu.Lock()
	defer mu.Unlock()
	g, ok := grants[id]
	if !ok || g.service != service || !time.Now().Before(g.expires) || !hmac.Equal(request[36:], mac(g.secret, request[:36])) {
		return nil
	}
	delete(grants, id)
	return mac(g.secret, request)
}
