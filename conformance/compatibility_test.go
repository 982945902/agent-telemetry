package conformance

import (
	"embed"
	"encoding/json"
	"maps"
	"testing"

	"agent-telemetry/spec"
)

// Keep this historical contract independent of the binding generator.
//
//go:embed v1.*.json
var releases embed.FS

func TestV1Compatibility(t *testing.T) {
	if !spec.Compatible(spec.Version) {
		t.Fatal("update version negotiation first")
	}
	entries, err := releases.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range entries {
		t.Run(file.Name(), func(t *testing.T) {
			b, err := releases.ReadFile(file.Name())
			if err != nil {
				t.Fatal(err)
			}
			var old map[string]spec.Definition
			if err := json.Unmarshal(b, &old); err != nil {
				t.Fatal(err)
			}
			checkContract(t, old, file.Name() == "v"+spec.Version+".json")
		})
	}
}

func checkContract(t *testing.T, old map[string]spec.Definition, currentRelease bool) {
	for name, def := range old {
		current, ok := spec.Events[name]
		if !ok || !maps.Equal(current.Required, def.Required) {
			t.Errorf("removed or incompatible event %s", name)
			continue
		}
		for key, typ := range def.Optional {
			if current.Optional[key] != typ {
				t.Errorf("changed optional field %s.%s", name, key)
			}
		}
		if currentRelease && !maps.Equal(current.Optional, def.Optional) {
			t.Errorf("bump minor version for new fields on %s", name)
		}
	}
	if currentRelease && len(spec.Events) != len(old) {
		t.Fatal("new event requires minor version bump")
	}
}
func TestUnknownFieldPolicy(t *testing.T) {
	for _, version := range []string{"1.0.0", "1.0.3", spec.Version, "1.1", "1.2.3-x", "2.0.0", "1.00.1"} {
		if _, err := spec.Validate("run.started", version, map[string]any{"extra": "private"}); err == nil {
			t.Errorf("accepted %q", version)
		}
	}
	row := map[string]any{"model": "small", "extra": "private text"}
	n, err := spec.Validate("run.started", "1.2.0", row)
	if err != nil || n != 1 || len(row) != 1 || row["model"] != "small" {
		t.Fatalf("unsafe forward projection: %v %d %v", row, n, err)
	}
	if _, err = spec.Validate("experimental.bench", "1.0.0", map[string]any{"latency": 1.5, "ok": true}); err != nil {
		t.Fatal(err)
	}
	if _, err = spec.Validate("experimental.bench", "1.0.0", map[string]any{"answer": "content"}); err == nil {
		t.Fatal("text permitted in experiments")
	}
}
