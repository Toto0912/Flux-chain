package settings

import wire "github.com/Toto0912/Flux-chain/shared/protocol"

// BotCipher preserves the encrypted v1.2.7 telegram_config column format.
func BotCipher(secret string) (*wire.AESCrypto, error) {
	return wire.NewAESCrypto("fluxchain-telegram-token:" + secret)
}
