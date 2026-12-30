// Package projection shares the HTTP response policy for Integration hosts.
package projection

import (
	"encoding/json"

	integrationsdk "github.com/domainry/domainry-integration-sdk"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

// Provider-specific diagnostics can contain private account data or response
// bodies. Keep only the fixed facts needed by the administrative probe view.
func Probe(result integrationsdk.ConnectionTestResult) integrationsdk.ConnectionTestResult {
	result.Connection.Config = nil
	result.Connection.SecretRefs = nil
	result.Response, _ = json.Marshal(integrationmodel.ReadProbeFacts(result.Response))
	return result
}

// ProbeResponse keeps completed negative checks distinct from transport,
// authorization and persistence failures. No provider error text is exposed.
func ProbeResponse(result integrationsdk.ConnectionTestResult, err error) (integrationsdk.ConnectionTestResult, error) {
	if err != nil && !(result.Operation == "test_connection" && result.Receipt.MessageID != "" && result.Receipt.Status == integrationsdk.DeliveryStatusFailed && result.Receipt.ErrorCode == "probe_failed") {
		return integrationsdk.ConnectionTestResult{}, err
	}
	return Probe(result), nil
}
