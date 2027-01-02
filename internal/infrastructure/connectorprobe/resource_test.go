package connectorprobe

import (
	"encoding/json"
	"testing"

	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

func TestExpectedWorkspaceRequiresVerifiedProbe(t *testing.T) {
	expectation, err := Plan("collaboration", "slack", nil, json.RawMessage(`{"expected_workspace_id":"TA1"}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ raw, ref, code string }{
		{`{"team_id":"TA1"}`, "resource:workspace", ""},
		{`{"team_id":"TB2"}`, "", "resource_mismatch"},
		{`{"team_id":"TA1","configuration_only":true}`, "", "resource_unverified"},
		{`{"team_id":"TA1","partial":true}`, "", "resource_unverified"},
		{`{"team_id":"TA1","capture":true}`, "", "resource_unverified"},
		{`{"team_id":"TA1","external_verified":"false"}`, "", "resource_unverified"},
	} {
		raw := json.RawMessage(tc.raw)
		if ref, code := expectation.Compare(raw, model.ReadProbeFacts(raw)); ref != tc.ref || code != tc.code {
			t.Errorf("Compare(%s) = %q, %q", tc.raw, ref, code)
		}
	}
}
