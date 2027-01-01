package nft

import (
	"bytes"
	"encoding/json"
	"errors"
)

// SignPlan hashes exactly the fields sent to the node. Maps give stable key
// ordering without changing array priority or converting counters to float64.
func SignPlan(q *PlanRequest) error {
	b, err := json.Marshal(q.Items)
	if err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var items []map[string]any
	if err := d.Decode(&items); err != nil {
		return err
	}
	q.PlanDigest = WirePlanDigest(q.Action, q.Revision, q.PolicyEpoch, items)
	q.RequestDigest = q.PlanDigest
	return nil
}

type Identity struct{ InstanceID, BootID, NetNS string }

func (r PlanReceipt) VerifyPlan(q PlanRequest, identity Identity) error {
	if r.OperationID != q.OperationID || r.CommandID != q.CommandID || r.NodeID != q.NodeID || r.SessionID != q.SessionID || r.Action != q.Action || r.StepID != q.StepID || r.Owner != q.Owner || r.Revision != q.Revision || r.PolicyEpoch != q.PolicyEpoch || r.RequestDigest != q.RequestDigest {
		return errors.New("plan response identity mismatch")
	}
	if !r.Success {
		if r.FailureCode == "" || r.ErrorCategory == "" {
			return errors.New("incomplete rejection")
		}
		return nil
	}
	phase := "ACTIVE"
	if q.Action == "prepare" {
		phase = "PREPARED"
	}
	if r.Phase != phase || r.InstanceID == "" || r.BootID == "" || r.NetNS == "" || identity != (Identity{r.InstanceID, r.BootID, r.NetNS}) || r.KernelDigest == "" || r.ActualDigest == "" || len(q.Items) == 0 || len(r.ResourceResults) != len(q.Items) {
		return errors.New("incomplete plan readback")
	}
	expected := r.ActualDigest
	r.ActualDigest = r.KernelDigest
	r.BindReadback()
	if r.ActualDigest != expected {
		return errors.New("plan readback digest mismatch")
	}
	items := map[string]PlanItem{}
	for _, it := range q.Items {
		items[it.ResourceID] = it
	}
	for _, row := range r.ResourceResults {
		it, ok := items[row.ResourceID]
		if !ok || !row.Present || !row.Verified || row.Token == 0 || row.Generation != it.Generation || row.PolicyEpoch != q.PolicyEpoch || row.Draining != it.Draining || row.Fenced != (it.Paused || q.Action == "prepare") {
			return errors.New("unverified plan resource")
		}
		delete(items, row.ResourceID)
	}
	return nil
}
