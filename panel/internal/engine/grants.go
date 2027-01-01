package engine

import (
	"context"
	"database/sql"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// The current account must still own the entitlement. The original
// tunnel/grant remains the authority for a draining, moved generation.
// Duplicated grants are rejected; joining them directly would duplicate
// the resource in a renewal request.
const grantSource = `SELECT r.node_id,r.owner_id,r.owner_kind,r.resource_id,r.generation,r.token,r.state,r.lease_until,r.meter_blocked,r.policy_epoch,c.instance_id,` + store.OriginSQL + ` AS origin,
 CASE WHEN u.status=1 AND f.status=1 AND f.effective_engine='nftables' AND f.user_id=b.user_id
 AND t.status=1 AND b.source_version='2.0.0' AND b.settlement_status IN ('ACTIVE','FROZEN')
 AND (u.role_id=0 OR CAST(u.in_flow AS DECIMAL(32))+u.out_flow < CAST(u.flow AS DECIMAL(32))*1073741824)
 AND ((g.id IS NULL AND b.user_tunnel_id IS NULL AND u.role_id=0)
  OR (g.id=b.user_tunnel_id AND g.status=1 AND g.speed_id IS NULL
  AND CAST(g.in_flow AS DECIMAL(32))+g.out_flow<CAST(g.flow AS DECIMAL(32))*1073741824))
 AND NOT EXISTS(SELECT 1 FROM user_tunnel z WHERE z.user_id=u.id AND z.tunnel_id=t.id AND (g.id IS NULL OR z.id<>g.id))
 THEN LEAST(u.exp_time,COALESCE(g.exp_time,u.exp_time)) ELSE 0 END AS expiry
 FROM engine_resource r JOIN forward f ON f.id=r.owner_id
 LEFT JOIN user u ON u.id=f.user_id
 LEFT JOIN engine_usage_binding b ON b.binding_id=r.binding_id AND b.node_id=r.node_id AND b.owner_kind=r.owner_kind AND b.owner_id=r.owner_id
 LEFT JOIN tunnel t ON t.id=b.tunnel_id AND (r.state='draining' OR f.tunnel_id=t.id)
 LEFT JOIN user_tunnel g ON g.id=b.user_tunnel_id AND g.user_id=u.id AND g.tunnel_id=t.id
 LEFT JOIN engine_operation o ON o.op_id=r.op_id
 LEFT JOIN engine_usage_cursor c ON c.node_id=r.node_id AND c.resource_id=r.resource_id AND c.meter_epoch=r.meter_epoch
 WHERE r.node_id=? AND r.engine='nftables' AND r.owner_kind='forward'
 AND ((r.state='active' AND r.generation=f.confirmed_rev) OR (r.state='draining' AND r.generation<f.confirmed_rev))
 AND f.status=1 AND f.effective_engine='nftables' AND r.policy_epoch<=f.policy_epoch
 AND NOT EXISTS (SELECT 1 FROM resource_authority a WHERE a.node_id=r.node_id AND a.owner_kind=r.owner_kind AND a.owner_id=r.owner_id AND a.generation=r.generation)
 UNION ALL
 SELECT r.node_id,r.owner_id,r.owner_kind,r.resource_id,r.generation,r.token,r.state,r.lease_until,r.meter_blocked,r.policy_epoch,c.instance_id,` + store.OriginSQL + ` AS origin,
 IF(u.status=1 AND u.role_id=0,u.exp_time,0) AS expiry
 FROM engine_resource r JOIN forward_chain f ON f.id=r.owner_id
 LEFT JOIN user u ON u.id=f.user_id
 LEFT JOIN engine_operation o ON o.op_id=r.op_id
 LEFT JOIN engine_usage_cursor c ON c.node_id=r.node_id AND c.resource_id=r.resource_id AND c.meter_epoch=r.meter_epoch
 WHERE r.node_id=? AND r.engine='nftables' AND r.owner_kind='chain'
 AND ((r.state='active' AND r.generation=f.confirmed_rev) OR (r.state='draining' AND r.generation<f.confirmed_rev))
 AND f.status=1 AND f.effective_engine='nftables' AND r.policy_epoch<=f.policy_epoch
 AND NOT EXISTS (SELECT 1 FROM resource_authority a WHERE a.node_id=r.node_id AND a.owner_kind=r.owner_kind AND a.owner_id=r.owner_id AND a.generation=r.generation)
 ORDER BY lease_until,resource_id`

func Grants(ctx context.Context, q store.Queryer, node int64) ([]Grant, error) {
	rows, err := store.Rows(ctx, q, grantSource, node, node)
	if err != nil {
		return nil, err
	}
	out := make([]Grant, 0, len(rows))
	for _, r := range rows {
		origin, previous := r.S("origin"), r.S("instance_id")
		if origin == "" {
			origin = previous
		}
		out = append(out, Grant{Resource: Resource{node, r.S("resource_id"), r.I("generation")}, Owner: nft.OwnerRef{Kind: r.S("owner_kind"), ID: r.I("owner_id")}, Epoch: r.I("policy_epoch"), Token: uint16(r.I("token")), Drain: r.S("state") == "draining", End: r.I("lease_until"), Limit: r.I("expiry"), Instance: origin, Blocked: r.Bool("meter_blocked") || previous != "" && previous != origin})
	}
	return out, nil
}

// Update only the observed generation. A pause, switch, meter failure or
// new deployment committed during the RPC takes precedence.
func SaveRenewal(ctx context.Context, db *store.DB, rows []Observation) error {
	return db.Tx(ctx, func(tx *sql.Tx) error {
		now := time.Now().UnixMilli()
		for i, v := range rows {
			if !v.Confirmed && !v.Fenced {
				continue
			}
			state := "active"
			if v.Drain {
				state = "draining"
			}
			res, e := tx.ExecContext(ctx, `UPDATE engine_resource SET lease_until=?,updated_at=? WHERE node_id=? AND resource_id=? AND owner_kind=? AND owner_id=? AND generation=? AND policy_epoch=? AND token=? AND state=? AND lease_until=? AND engine='nftables' AND (meter_blocked=0 OR ?=0)`, v.Until, now, v.Node, v.ID, v.Owner.Kind, v.Owner.ID, v.Generation, v.Epoch, v.Token, state, v.End, v.Until)
			if e != nil {
				return e
			}
			if n, e := res.RowsAffected(); e != nil {
				return e
			} else if n != 1 {
				rows[i].Confirmed = false
				rows[i].Fenced = false
				rows[i].Reason = "LEASE_SCOPE"
				rows[i].Possible = max(v.Possible, v.Until)
			}
		}
		return nil
	})
}
