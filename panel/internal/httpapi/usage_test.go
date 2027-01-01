package httpapi

import (
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"testing"
)

func TestMaintenanceEstimateAcrossGrants(t *testing.T) {
	const MiB = 1 << 20
	var r reading
	at := int64(700000)
	for i := 0; i < 3; i++ {
		// Two simultaneous rated flows, 6 and 4 Mbit/s respectively.
		a, b := uint64(i)*3750000, uint64(i)*2500000
		sample := wire.AccountSample{Known: true, UserID: 2, GrantID: 7, UserCharged: a + b, RestrictedCharged: a + b, Charged: a, UserLimited: true, GrantLimited: true, UserLeft: 600 * MiB, GrantLeft: 200 * MiB, OfflineLeft: 108 * MiB, Unconfirmed: 20 * MiB}
		at += 5000
		r = measure(r, "current", sample, at, at)
	}
	check := func(until int64, expected float64, cause string) {
		h := estimate(r, at, until, "出口许可", true)
		if h.Seconds == nil || *h.Seconds != expected || h.Cause != cause {
			t.Fatalf("forecast %+v", h)
		}
	}
	check(at+7200000, 90.6, "离线保护额度")
	check(at+45000, 45, "出口许可")
	r.GrantLeft = 30000000
	check(at+60000, 40, "隧道授权余额")
	r.UserLeft = 12500000
	check(at+60000, 10, "用户余额")
	for _, v := range []horizon{estimate(r, at+30000, at+45000, "出口许可", true), estimate(r, at, at+45000, "出口许可", false)} {
		if v.Seconds != nil || v.Limitation == "" || v.MaxSeconds == nil {
			t.Fatal(v)
		}
	}
	r.Current.User = 0
	if h := estimate(r, at, at+45000, "出口许可", true); h.Seconds != nil || h.Limitation == "" {
		t.Fatal(h)
	}
	r.OfflineLeft = 0
	check(at+45000, 0, "离线保护额度")
	if v := measure(r, "next", r.AccountSample, at+5000, at+5000); v.Intervals != 0 {
		t.Fatal(v)
	}
}

func TestUnmeteredForecastUsesVerifiedDeadline(t *testing.T) {
	a := new(App)
	v := &ruleView{Steps: []memberView{{Purpose: "current", Role: "entry", Online: true, ObservedAt: 1000, Until: 200000, State: "running"}}}
	report := a.forecast(v, 150000, false)
	h := report["estimate"].(horizon)
	if h.Seconds == nil || *h.Seconds != 50 || report.I("at") != 1000 || report.Bool("historical") {
		t.Fatal(report)
	}
}
