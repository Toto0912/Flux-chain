module github.com/Toto0912/Flux-chain/panel

go 1.23.0

toolchain go1.23.4

require github.com/Toto0912/Flux-chain/shared v0.0.0

replace github.com/Toto0912/Flux-chain/shared => ../shared

require (
	github.com/go-sql-driver/mysql v1.8.1
	github.com/gorilla/websocket v1.5.3
	golang.org/x/crypto v0.31.0
	golang.org/x/image v0.23.0
)

require (
	filippo.io/edwards25519 v1.1.0 // indirect
	golang.org/x/text v0.21.0 // indirect
)
