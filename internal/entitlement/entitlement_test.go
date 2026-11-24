package entitlement

import (
	"encoding/json"
	"testing"
)

func TestAllowsToolRequiresCapabilityAndMatchingGrant(t *testing.T) {
	plan := Plan{Capabilities: map[string]json.RawMessage{"search_knowledge": []byte("{}"), "save_knowledge": []byte("{}")}}
	for _, tc := range []struct {
		name, tool, mode string
		grants           []Grant
		want             bool
	}{
		{name: "no grant", tool: "search_knowledge", mode: Read},
		{name: "read grant", tool: "search_knowledge", mode: Read, grants: []Grant{{Mode: Read}}, want: true},
		{name: "write grant", tool: "save_knowledge", mode: Write, grants: []Grant{{Mode: Write}}, want: true},
		{name: "read doesn't allow write", tool: "save_knowledge", mode: Write, grants: []Grant{{Mode: Read}}},
		{name: "write doesn't allow read", tool: "search_knowledge", mode: Read, grants: []Grant{{Mode: Write}}},
		{name: "missing capability", tool: "grep_knowledge", mode: Read, grants: []Grant{{Mode: Read}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := Snapshot{Plan: plan, Grants: tc.grants}
			if actual := snapshot.AllowsTool(tc.tool, tc.mode); actual != tc.want {
				t.Fatalf("AllowsTool = %t, want %t", actual, tc.want)
			}
		})
	}
}
