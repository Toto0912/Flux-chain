package protocol

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestTypedControlBodies(t *testing.T) {
	now := time.Now().UnixMilli()
	for _, k := range []string{"ConfirmPause", "PauseService", "ResumeService", "DeleteService", "SetProtocol", "NftFenceService", "NftRenewLease"} {
		if op, ok := Lookup(k); !ok || !op.Mutating {
			t.Errorf("%s changes node state", k)
		}
	}
	m := CommandMessage{WireMajor: Major, ControlSession: "s", RequestId: "r", IssuedAt: now, Type: "ConfirmPause"}
	for _, invalid := range []any{map[string]any{"services": true}, json.RawMessage("null"), []int{1}, json.RawMessage(`{"services":[true]}`)} {
		m.Data = invalid
		if m.Validate("s", Features()) == nil {
			t.Errorf("bad ConfirmPause input accepted %v", invalid)
		}
	}
	m.Data = map[string]any{"services": []string{"f1"}}
	if m.Validate("s", Features()) != nil {
		t.Fatal("valid input rejected")
	}
	r := CommandResponse{WireMajor: Major, ControlSession: "s", RequestId: "r", IssuedAt: now, Type: m.Type + "Response", Success: true, Data: map[string]string{"f1": "paused"}}
	raw, _ := json.Marshal(r)
	if _, err := ReadResponse(raw, "s"); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{
		bytes.Replace(raw, []byte(`"f1":"paused"`), []byte(`"f1":1`), 1),
		bytes.Replace(raw, []byte(`"message":""`), []byte(`"message":null`), 1),
	} {
		if _, err := ReadResponse(bad, "s"); err == nil {
			t.Errorf("bad pause receipt accepted %s", bad)
		}
	}
}

// Exercise every command codec independently of its business preconditions.
// Preparing a plan still needs an actual owner, session and digest (tested in
// TestActivateAndReadback); this checks wire shapes, routing and reply association.
func TestCommandCodecs(t *testing.T) {
	session := "sample"
	now := time.Now().UnixMilli()
	for _, op := range Operations() {
		t.Run(op.Name, func(t *testing.T) {
			if op.Request == nil || op.Lane > NftDiagnosticLane || op.Priority > Probe || (op.Priority == Urgent) != (op.Lane == NftControlLane) {
				t.Fatal(op)
			}
			specimen := func(typ reflect.Type) any {
				switch typ.Kind() {
				case reflect.Map:
					return reflect.MakeMap(typ).Interface()
				case reflect.Slice:
					return reflect.MakeSlice(typ, 1, 1).Interface()
				default:
					return reflect.Zero(typ).Interface()
				}
			}
			msg := CommandMessage{WireMajor: Major, ControlSession: session, RequestId: "req", Type: op.Name, IssuedAt: now, Data: specimen(op.Request)}
			b, err := json.Marshal(msg)
			if err != nil {
				t.Fatal(err)
			}
			req, err := DecodeCommand(b)
			if err != nil || req.Type != op.Name || !matches(req.Data, op.Request) {
				t.Fatalf("request codec: %v", err)
			}
			req.Data = true
			if req.Validate(session, Features()) == nil {
				t.Fatal("invalid command accepted")
			}
			resp := CommandResponse{WireMajor: Major, ControlSession: session, RequestId: "req", Type: ResponseType(op.Name), IssuedAt: now, Success: true}
			if op.Reply != nil {
				resp.Data = specimen(op.Reply)
			}
			b, err = json.Marshal(resp)
			if err != nil {
				t.Fatal(err)
			}
			result, err := ReadResponse(b, session)
			if err != nil || !result.Success || result.RequestId != req.RequestId || result.Type != op.Name+"Response" {
				t.Fatalf("receipt codec: %v", err)
			}
			if op.Reply != nil {
				resp.Data = false
				b, _ = json.Marshal(resp)
				if _, err = ReadResponse(b, session); err == nil {
					t.Fatal("wrong result type accepted")
				}
			}
			resp.Success = false
			resp.ErrorKind = "BUSY"
			resp.Data = nil
			b, _ = json.Marshal(resp)
			result, err = ReadResponse(b, session)
			if err != nil || result.Data != nil || result.ErrorKind != "BUSY" || result.Success {
				t.Fatal("lost failure semantics")
			}
		})
	}
}

func TestRawCommandScope(t *testing.T) {
	var msg json.RawMessage
	fixture(t, "nft/activate/cross-node-first-deploy/request", &msg)
	m, err := DecodeCommand(msg)
	if err != nil {
		t.Fatal(err)
	}
	m.IssuedAt = time.Now().UnixMilli()
	if m.Validate(m.ControlSession, Features()) != nil || m.Validate("other", Features()) == nil {
		t.Fatal("session or large integer changed during decoding")
	}
	p := ProtocolPatch{HTTP: new(int)}
	b, _ := json.Marshal(p)
	if string(b) != `{"http":0}` {
		t.Fatal("omitted and explicitly disabled protocols must remain distinct")
	}
}
