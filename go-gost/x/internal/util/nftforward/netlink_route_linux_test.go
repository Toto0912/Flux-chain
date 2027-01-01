//go:build linux

package nftforward

import (
	"testing"
	"time"
)

func TestRepointMonotonicLease(t *testing.T) {
	for _, tc := range []struct {
		name  string
		end   time.Duration
		renew bool
	}{
		{"fresh candidate", 120 * time.Second, true},
		{"unchanged peer", 92 * time.Second, false},
		{"shortened", 60 * time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := &LiveFamilyState{Leases: map[uint16]int{8: 92}, LeaseExpires: map[uint16]time.Duration{8: 92*time.Second - time.Millisecond*30}}
			grant := LeaseGrant{MonoDeadline: time.Now().Add(tc.end), MaxSec: 120}
			if !tc.renew {
				grant.MonoDeadline = grant.MonoDeadline.Add(time.Second / 2)
			}
			cf := &CompiledFamily{Leases: map[uint16]int{8: 0}, LeaseGrants: map[uint16]LeaseGrant{8: grant}}
			diff := diffFamily(live, cf)
			if (len(diff.LeaseAdd) == 1) != tc.renew || len(diff.LeaseDel) != len(diff.LeaseAdd) {
				t.Fatalf("unexpected kernel lease changes: %+v", diff.LeaseAdd)
			}
			if tc.renew && (diff.LeaseAdd[0].Token != 8 || diff.LeaseAdd[0].Grant != grant) {
				t.Fatal("grant did not follow the original token")
			}
		})
	}
}

func TestPortHandoffKeepsFencedCounters(t *testing.T) {
	for _, ip := range []string{"0.0.0.0", "10.17.0.1"} {
		it := stage1Item("handoff")
		it.Listen.IP = ip
		it.Paused = true
		pair := []AppliedItem{{Item: it, Token: 8}}
		check := func(managed int) {
			t.Helper()
			cf, err := compileFamily("local", 4, pair, []uint16{8}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(cf.ManagedIP)+len(cf.ManagedAny) != managed || !cf.Drops[8] || !cf.Tokens[8] || len(cf.Counters) != 2 || len(cf.IngressAny)+len(cf.IngressIP)+len(cf.Leases) != 0 {
				t.Fatalf("invalid paused or yielded port for %s, managed=%d", ip, managed)
			}
		}
		check(1)
		pair[0].Yielded = true
		check(0)
		if _, err := compileFamily("local", 4, pair, nil, nil, nil); err == nil {
			t.Fatal("port handed off without a token fence")
		}
	}
}
