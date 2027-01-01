package engine

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"

	"github.com/Toto0912/Flux-chain/panel/internal/store"
	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

var ErrOccupied = errors.New("port reservation conflict")

// Reserve is part of the transaction which creates the operation and its
// billing binding. Claiming an active port stages a second reference without
// transferring ownership until the new revision has been confirmed.
func Reserve(ctx context.Context, tx *sql.Tx, owner nft.OwnerRef, op string, requested Ports, at int64) error {
	if owner.ID <= 0 || owner.Kind != "forward" && owner.Kind != "chain" || op == "" || len(requested) == 0 {
		return ErrOccupied
	}
	for _, node := range slices.Sorted(maps.Keys(requested)) {
		ports := slices.Clone(requested[node])
		slices.Sort(ports)
		if len(ports) == 0 || node <= 0 {
			return ErrOccupied
		}
		for i, port := range ports {
			if port <= 0 || port > 65535 || i > 0 && ports[i-1] == port {
				return ErrOccupied
			}
			// Serialize on the primary key even when this is the first reservation.
			_, err := tx.ExecContext(ctx, `INSERT INTO node_port_reservation(node_id,port,owner_kind,owner_id,reservation_id,phase,updated_at) VALUES(?,?,?,?,?,'PREPARING',?) ON DUPLICATE KEY UPDATE port=VALUES(port)`, node, port, owner.Kind, owner.ID, op, at)
			if err != nil {
				return err
			}
			r, e := store.One(ctx, tx, "SELECT * FROM node_port_reservation WHERE node_id=? AND port=? FOR UPDATE", node, port)
			if e != nil {
				return e
			}
			if owner.Kind != r.S("owner_kind") || owner.ID != r.I("owner_id") {
				return ErrOccupied
			}
			if r.S("reservation_id") == op && r.S("phase") != "DRAINING" {
				continue
			}
			if r.S("phase") != "ACTIVE" || r.S("resource_ref") != "" && r.S("resource_ref") != op {
				return ErrOccupied
			}
			if e = store.RequireOne(ctx, tx, "UPDATE node_port_reservation SET resource_ref=?,updated_at=? WHERE node_id=? AND port=?", op, at, node, port); e != nil {
				return e
			}
		}
	}
	return nil
}

// Both functions require conclusive remote evidence before the caller may
// decide in favour of the old or new owner.
func ConfirmPorts(ctx context.Context, tx *sql.Tx, op string, at int64) error {
	if op == "" {
		return ErrOccupied
	}
	// A single UPDATE with an OR across the two secondary indexes can
	// lock unrelated rows in InnoDB, including another concurrent claimant.
	rows, err := store.Rows(ctx, tx, "SELECT node_id,port FROM node_port_reservation WHERE reservation_id=? OR resource_ref=? ORDER BY node_id,port", op, op)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return ErrOccupied
	}
	for _, r := range rows {
		if err := store.RequireOne(ctx, tx, `UPDATE node_port_reservation SET reservation_id=?,phase='ACTIVE',resource_ref=NULL,updated_at=?
 WHERE node_id=? AND port=? AND ((reservation_id=? AND phase IN ('PREPARING','PREPARED','UNCONFIRMED','ACTIVE')) OR (resource_ref=? AND phase='ACTIVE'))`,
			op, at, r.I("node_id"), r.I("port"), op, op); err != nil {
			return err
		}
	}
	return nil
}
func AbortPorts(ctx context.Context, tx *sql.Tx, op string) error {
	if op == "" {
		return ErrOccupied
	}
	if _, e := tx.ExecContext(ctx, "UPDATE node_port_reservation SET resource_ref=NULL WHERE resource_ref=? AND phase='ACTIVE'", op); e != nil {
		return e
	}
	_, err := tx.ExecContext(ctx, "DELETE FROM node_port_reservation WHERE reservation_id=? AND phase IN ('PREPARING','PREPARED','UNCONFIRMED')", op)
	return err
}
