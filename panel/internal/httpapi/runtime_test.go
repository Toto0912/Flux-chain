package httpapi

import (
	"github.com/Toto0912/Flux-chain/panel/internal/permission"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"testing"
)

func TestObservationWithoutIngressDoesNotCountAsRunning(t *testing.T) {
	view := ruleView{DesiredState: permission.Enabled, Steps: []memberView{{Purpose: "current", Role: "exit", State: "running", Reason: "ok"}}}
	row := Row{"id": 1, "status": 1, "name": "双端转发", "runtime": &view}
	view.summarize(row, true)
	if view.ObservedState == "running" || menuState(row) == "运行中" {
		t.Fatal(view)
	}
	view = ruleView{DesiredState: permission.Enabled, Steps: []memberView{{Purpose: "current", Role: "entry", State: "stopped", Reason: "settlement"}}}
	view.summarize(row, false)
	if menuState(row) != "等待计费确认" || len(view.Steps) != 0 || view.DesiredState != permission.Enabled {
		t.Fatal(view)
	}
	view = ruleView{DesiredState: permission.Enabled, Steps: []memberView{{Purpose: "current", Role: "entry", State: "running", Reason: "ok"}}}
	view.summarize(row, false)
	if menuState(row) != "运行中" {
		t.Fatal(view)
	}
	row["status"] = -1
	if menuState(row) == "运行中" {
		t.Fatal(view)
	}
}
func TestInventoryEventReasons(t *testing.T) {
	for _, v := range []struct {
		o    wire.Observation
		want string
	}{
		{wire.Observation{Available: true}, ""},
		{wire.Observation{DenyRev: 4, AppliedRev: 4}, ""},
		{wire.Observation{Reason: "balance_protection"}, "balance_protection"},
		{wire.Observation{Reason: "not an event code"}, "unverified"},
	} {
		if got := blockedReason(v.o); got != v.want {
			t.Fatal(got)
		}
	}
}
