package permission

import (
	"github.com/Toto0912/Flux-chain/panel/internal/billing"
	"testing"
)

func TestCompatibilityD01(t *testing.T) {
	const now = int64(1700000000000)
	var compared, allowed int
	for _, admin := range []bool{false, true} {
		for _, engine := range []string{"gost", "nftables"} {
			for _, issue := range []string{"none", "noGrant", "userExpired", "grantExpired", "userFull", "grantFull", "limited", "userPaused", "grantPaused", "tunnelPaused", "wrongUser"} {
				u := Row{"id": int64(2), "role_id": int64(1), "flow": int64(1), "exp_time": now + 60000, "status": int64(1)}
				if admin {
					u["role_id"] = int64(0)
				}
				g := Row{"id": int64(6), "user_id": int64(2), "tunnel_id": int64(8), "flow": int64(1), "exp_time": now + 60000, "status": int64(1)}
				tun := Row{"id": int64(8), "status": int64(1)}
				switch issue {
				case "noGrant":
					g = nil
				case "userExpired":
					u["exp_time"] = now - 1
				case "grantExpired":
					g["exp_time"] = now - 1
				case "userFull":
					u["in_flow"] = int64(1 << 30)
				case "grantFull":
					g["out_flow"] = int64(1 << 30)
				case "limited":
					g["speed_id"] = int64(4)
				case "userPaused":
					u["status"] = int64(0)
				case "grantPaused":
					g["status"] = int64(0)
				case "tunnelPaused":
					tun["status"] = int64(0)
				case "wrongUser":
					u["id"] = int64(3)
				}
				// Compare with the two former checks: forward_store.allowed
				// followed by nft_preflight.forwardCheck for an ordinary tunnel.
				prior := u.I("status") == 1 && tun.I("status") == 1 && u.I("id") == 2
				if g == nil {
					prior = prior && u.I("role_id") == 0
				} else {
					prior = prior && billing.Valid(u, now) && billing.Valid(g, now)
				}
				if engine == "nftables" && g.I("speed_id") > 0 {
					prior = false
				}
				actual := (Facts{User: u, Grant: g, Tunnel: tun, UID: 2, Engine: engine}).Allowed(now)
				if actual != prior {
					t.Fatalf("admin=%t engine=%s issue=%s want=%t", admin, engine, issue, prior)
				}
				compared++
				if actual {
					allowed++
				}
			}
		}
	}
	t.Logf("D01 compared=%d allowed=%d new=0", compared, allowed)
}
