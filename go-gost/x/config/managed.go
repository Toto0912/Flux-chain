package config

import "github.com/Toto0912/Flux-chain/shared/protocol/gost"

func IsManagedForward(name string) bool { return gost.IsManagedForward(name) }
func IsChainIngress(name string) bool   { return gost.IsChainIngress(name) }
