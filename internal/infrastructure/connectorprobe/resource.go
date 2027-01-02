// Package connectorprobe adapts the fixed results of existing SDK testers.
// Expectations never change provider requests or authorize business operations.
package connectorprobe

import (
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

type Expectation struct {
	field, expected, successRef string
}

var workspaceID = regexp.MustCompile(`^T[A-Z0-9]{1,63}$`)
var invalidInput = errors.New("invalid connection probe expectation")

// Plan accepts no transport parameters, business payload or requested method.
func Plan(kind, provider string, config map[string]any, input, payload json.RawMessage) (Expectation, error) {
	if len(input) > 0 && len(payload) > 0 {
		return Expectation{}, invalidInput
	}
	if len(payload) > 0 {
		input = payload
	}
	var fields map[string]json.RawMessage
	if len(input) > 0 && (len(input) > 512 || json.Unmarshal(input, &fields) != nil || fields == nil) {
		return Expectation{}, invalidInput
	}
	if len(fields) > 0 {
		var id string
		if kind != "collaboration" || provider != "slack" || len(fields) != 1 || json.Unmarshal(fields["expected_workspace_id"], &id) != nil || !workspaceID.MatchString(id) {
			return Expectation{}, invalidInput
		}
		return Expectation{field: "team_id", expected: id, successRef: "resource:workspace"}, nil
	}
	if kind == "file_storage" && provider == "s3" {
		bucket, _ := config["bucket"].(string)
		return Expectation{field: "bucket", expected: strings.TrimSpace(bucket), successRef: "resource:bucket"}, nil
	}
	return Expectation{}, nil
}

// Compare must run only after a successful external connection test. The
// actual and expected identifiers are never returned or added to history.
func (e Expectation) Compare(details json.RawMessage, facts model.ProbeFacts) (resultRef, errorCode string) {
	if e.field == "" {
		return "", ""
	}
	var fields map[string]any
	if !facts.VerifiedByTester() || e.expected == "" || json.Unmarshal(details, &fields) != nil {
		return "", "resource_unverified"
	}
	actual, _ := fields[e.field].(string)
	if actual == "" {
		return "", "resource_unverified"
	}
	if actual != e.expected {
		return "", "resource_mismatch"
	}
	return e.successRef, ""
}
