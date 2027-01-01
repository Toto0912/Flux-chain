package decision

import "testing"

func TestReducedCapKeepsUnconfirmedDebt(t *testing.T) {
	const MiB = 1 << 20
	q := Quota{Offline: 108 * MiB, User: 300 * MiB, Unconfirmed: 20 * MiB, UserLimited: true}
	q.TightenOffline(32 * MiB)
	if q.Remaining(0, true) != 12*MiB {
		t.Fatal("unconfirmed usage was lost")
	}
	q.TightenOffline(16 * MiB)
	q.TightenOffline(128 * MiB)
	if q.Remaining(0, true) != 0 || q.Remaining(0, false) != 300*MiB || q.Unconfirmed != 20*MiB {
		t.Fatal(q)
	}
}
