package crypto

import "github.com/Toto0912/Flux-chain/shared/protocol"

// Preserve internal imports of the shared transport cipher.
type AESCrypto = protocol.AESCrypto

func NewAESCrypto(secret string) (*AESCrypto, error) { return protocol.NewAESCrypto(secret) }
