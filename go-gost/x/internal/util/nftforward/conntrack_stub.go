//go:build !linux

package nftforward

import "context"

func listConntrack(context.Context) ([]ConntrackFlow, error) {
	return nil, errUnsupportedOS
}

func deleteConntrackByTuple(context.Context, map[uint16]PlanItem) error {
	return errUnsupportedOS
}
