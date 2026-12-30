package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-foundation/requestcontext"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-orm/query"
)

const connectionTestOperation = "test_connection"

func (s *ManagementStore) recordConnectionTest(ctx context.Context, connection integrationsdk.Connection, result integrationsdk.ConnectionTestResult, started time.Time, probeErr error, revision string) error {
	receipt := result.Receipt
	completed := time.Now().UTC()
	// Keep the normal request deadline for the provider call. Its outcome can
	// still be recorded if the client disconnects before reading the response.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, connection.TenantID,
		subjectFenceReference{"connection", "", connection.Key}, subjectFenceReference{"row", "_integration_invocations", receipt.MessageID}); err != nil {
		return err
	}
	summary := map[string]any{"connection_updated_at": connection.UpdatedAt, "credential_revision": revision}
	facts := integrationmodel.ReadProbeFacts(result.Response)
	// This is a successful tester invocation, not an attestation of every resource.
	if probeErr == nil && receipt.Status == integrationsdk.DeliveryStatusSucceeded && !facts.ConfigurationOnly() && !facts.Capture && facts.CheckFailure == "" && (facts.Connected == nil || *facts.Connected) {
		summary["tester_succeeded"] = true
	}
	if facts.PriceChecked {
		summary["price_checked"] = true
	}
	if facts.WebhookChecked {
		summary["webhook_checked"] = true
	}
	if facts.CheckFailure != "" {
		summary["check_failure"] = facts.CheckFailure
	}
	if facts.ConfigurationOnly() {
		summary["configuration_only"] = true
	}
	if facts.LiveMode != nil {
		summary["livemode"] = *facts.LiveMode
	}
	if receipt.ErrorCode == "provider_unavailable" || receipt.ErrorCode == "probe_unsupported" {
		summary["unavailable"] = receipt.ErrorCode
	}
	switch receipt.ResultRef {
	case "resource:bucket", "resource:workspace":
		summary["resource_check"] = receipt.ResultRef
	}
	switch receipt.ErrorCode {
	case "resource_mismatch", "resource_unverified":
		summary["resource_check"] = receipt.ErrorCode
	}
	if facts.Capture || receipt.ResultRef == "capture:probe" || receipt.ResultRef == "capture:failed" {
		summary["kind"] = "development-capture-v1"
		summary["probe"] = true
	}
	metadata, err := json.Marshal(summary)
	if err != nil {
		return err
	}
	code := ""
	if receipt.Status != integrationsdk.DeliveryStatusSucceeded {
		code = "integration.connection_test_failed"
		// Some providers construct codes from remote response fields.
		// Only retain the SDK's closed recovery classification.
		if classification, ok := connector.ErrorClassificationOf(probeErr); ok {
			switch classification {
			case connector.ErrorPermanent, connector.ErrorRetryable, connector.ErrorUncertain:
				code += "." + string(classification)
			}
		}
	}
	stmt, args, err := query.NewInsertBuilder(s.dialect, "_integration_invocations").Columns(
		"invocation_id", "tenant_id", "connector_key", "provider_key", "connection_key", "operation", "status", "duration_ms", "request_ref", "error", "metadata_json", "created_at", "updated_at",
	).Values(
		receipt.MessageID, connection.TenantID, connection.ConnectorKey, connection.ProviderKey, connection.Key, connectionTestOperation, string(receipt.Status),
		completed.Sub(started).Milliseconds(), requestcontext.RequestID(ctx), code, string(metadata), started.UnixMilli(), completed.UnixMilli(),
	).Build()
	if err != nil {
		return err
	}
	if _, err := s.database.ExecContext(ctx, stmt, args...); err != nil {
		return fmt.Errorf("record Integration connection test receipt: %w", err)
	}
	return nil
}

// Missing capabilities are safe negative outcomes. They must not trigger a
// fallback call to a business operation or look like a rejected credential.
func unavailableProbe(c integrationsdk.Connection, id, code string) integrationsdk.ConnectionTestResult {
	return integrationsdk.ConnectionTestResult{Connection: c, Operation: connectionTestOperation,
		Receipt: integrationsdk.DeliveryReceipt{MessageID: id, Status: integrationsdk.DeliveryStatusFailed, ErrorCode: code}}
}
