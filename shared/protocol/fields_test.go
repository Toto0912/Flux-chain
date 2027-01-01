package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

// These examples are hand-written fragments of the two directions of a
// message, independent of the encoder. They pin key names, units and zero
// values, not the authorization or business preconditions for execution.
// The complete cross-node plan and receipt have separate semantic tests.
func TestCommandFields(t *testing.T) {
	var examples [][3]json.RawMessage
	fixture(t, "command-fields", &examples)
	seen := map[string]bool{}
	for _, example := range examples {
		var name string
		if err := Decode(example[0], &name); err != nil || seen[name] {
			t.Fatal("invalid or repeated command example", name)
		}
		seen[name] = true
		op, ok := Lookup(name)
		if !ok {
			t.Fatal("unregistered command example", name)
		}
		t.Run(name, func(t *testing.T) {
			checkFields(t, "request", example[1], op.Request)
			checkFields(t, "reply", example[2], op.Reply)
		})
	}
	for _, op := range Operations() {
		if !seen[op.Name] {
			t.Errorf("no independent example of %s", op.Name)
		}
	}
}

func checkFields(t *testing.T, path string, example json.RawMessage, typ reflect.Type) {
	t.Helper()
	if bytes.Equal(example, []byte("null")) {
		if typ != nil {
			t.Errorf("%s sample is missing", path)
		}
		return
	}
	if typ == nil {
		t.Fatalf("%s type is missing", path)
	}
	sample := reflect.New(typ).Interface()
	if err := Decode(example, sample); err != nil {
		t.Fatalf("%s %v", path, err)
	}
	var want, got any
	if err := Decode(example, &want); err != nil {
		t.Fatal(err)
	}
	if err := Convert(sample, &got); err != nil {
		t.Fatal(err)
	}
	containsFields(t, path, want, got)
}

func containsFields(t *testing.T, path string, want, got any) {
	t.Helper()
	switch w := want.(type) {
	case []any:
		values, ok := got.([]any)
		if !ok || len(values) != len(w) {
			t.Errorf("%s array changed", path)
			return
		}
		for i := range w {
			containsFields(t, fmt.Sprintf("%s[%d]", path, i), w[i], values[i])
		}
	case map[string]any:
		fields, ok := got.(map[string]any)
		if !ok {
			t.Errorf("%s must be an object", path)
			return
		}
		for k, v := range w {
			g, ok := fields[k]
			if !ok {
				t.Errorf("missing %s.%s", path, k)
				continue
			}
			containsFields(t, path+"."+k, v, g)
		}
	default:
		if !reflect.DeepEqual(want, got) {
			t.Errorf("%s differs, expected %v got %v", path, want, got)
		}
	}
}
