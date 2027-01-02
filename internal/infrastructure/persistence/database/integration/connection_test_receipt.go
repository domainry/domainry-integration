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
	"github.com/domainry/domainry-integration/internal/infrastructure/connectorprobe"
	"github.com/domainry/domainry-orm/query"
)

const connectionTestOperation = "test_connection"

// A test retains the configuration it actually used until the receipt is final.
type connectionTestAttempt struct {
	connection  integrationsdk.Connection
	id          string
	started     time.Time
	revision    string
	personal    bool
	expectation connectorprobe.Expectation
}

func (a connectionTestAttempt) metadata() map[string]any {
	return map[string]any{"connection_updated_at": a.connection.UpdatedAt, "credential_revision": a.revision}
}

// Admit a probe before contacting the provider. The database assigns the
// order even for requests in the same millisecond or on different hosts.
// No transaction stays open during the provider call.
func (s *ManagementStore) beginConnectionTest(ctx context.Context, attempt connectionTestAttempt) error {
	connection, id, started := attempt.connection, attempt.id, attempt.started
	if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, connection.TenantID,
		subjectFenceReference{"connection", "", connection.Key}, subjectFenceReference{"row", "_integration_invocations", id}); err != nil {
		return err
	}
	metadata, err := json.Marshal(attempt.metadata())
	if err != nil {
		return err
	}
	stmt, args, err := query.NewInsertBuilder(s.dialect, "_integration_invocations").Columns(
		"invocation_id", "tenant_id", "connector_key", "provider_key", "connection_key", "operation", "status", "duration_ms", "request_ref", "metadata_json", "created_at", "updated_at",
	).Values(
		id, connection.TenantID, connection.ConnectorKey, connection.ProviderKey, connection.Key, connectionTestOperation,
		string(integrationsdk.DeliveryStatusRunning), 0, requestcontext.RequestID(ctx), string(metadata), started.UnixMilli(), started.UnixMilli(),
	).Build()
	if err != nil {
		return err
	}
	if _, err := s.database.ExecContext(ctx, stmt, args...); err != nil {
		return fmt.Errorf("begin Integration connection test: %w", err)
	}
	return nil
}

func invocationOrder(operation string) []query.Order {
	if operation == connectionTestOperation {
		return []query.Order{query.Descending("id")}
	}
	return []query.Order{query.Descending("created_at"), query.Descending("id")}
}

type storedInvocation struct {
	id, status, metadata string
	updatedAt            int64
}

// Use registration order, not completion time. A delayed response cannot
// substitute an older invocation for a more recent failure.
func (s *ManagementStore) latestInvocation(ctx context.Context, c integrationsdk.Connection, operation string) (storedInvocation, error) {
	stmt, args, err := query.NewSelectBuilder(s.dialect, "_integration_invocations").
		Columns("invocation_id", "status", "metadata_json", "updated_at").
		Where(query.And(query.Equal("tenant_id", c.TenantID), query.Equal("connector_key", c.ConnectorKey),
			query.Equal("provider_key", c.ProviderKey), query.Equal("connection_key", c.Key), query.Equal("operation", operation))).
		OrderBy(query.Descending("id")).Limit(1).Build()
	if err != nil {
		return storedInvocation{}, err
	}
	var row storedInvocation
	err = s.database.QueryRowContext(ctx, stmt, args...).Scan(&row.id, &row.status, &row.metadata, &row.updatedAt)
	return row, err
}

func (s *ManagementStore) finishConnectionTest(ctx context.Context, attempt connectionTestAttempt, result integrationsdk.ConnectionTestResult, probeErr error) error {
	connection := attempt.connection
	receipt := result.Receipt
	if receipt.MessageID != attempt.id {
		return fmt.Errorf("Integration connection test receipt does not match its request")
	}
	completed := time.Now().UTC()
	// Keep the normal request deadline for the provider call. Its outcome can
	// still be recorded if the client disconnects before reading the response.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, connection.TenantID,
		subjectFenceReference{"connection", "", connection.Key}, subjectFenceReference{"row", "_integration_invocations", receipt.MessageID}); err != nil {
		return err
	}
	summary := attempt.metadata()
	facts := integrationmodel.ReadProbeFacts(result.Response)
	// This is a successful tester invocation, not an attestation of every resource.
	if probeErr == nil && receipt.Status == integrationsdk.DeliveryStatusSucceeded && facts.VerifiedByTester() {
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
	stmt, args, err := query.NewUpdateBuilder(s.dialect, "_integration_invocations").
		Set("status", string(receipt.Status)).Set("duration_ms", completed.Sub(attempt.started).Milliseconds()).
		Set("error", code).Set("metadata_json", string(metadata)).Set("updated_at", completed.UnixMilli()).
		Where(query.And(
			subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, connection.TenantID, "_integration_invocations", receipt.MessageID),
			query.Equal("tenant_id", connection.TenantID), query.Equal("connection_key", connection.Key),
			query.Equal("invocation_id", receipt.MessageID), query.Equal("operation", connectionTestOperation),
			query.Equal("status", string(integrationsdk.DeliveryStatusRunning)),
		)).Build()
	if err != nil {
		return err
	}
	update, err := s.database.ExecContext(ctx, stmt, args...)
	if err != nil {
		return fmt.Errorf("record Integration connection test receipt: %w", err)
	}
	n, err := update.RowsAffected()
	if err != nil {
		return fmt.Errorf("verify Integration connection test receipt: %w", err)
	}
	if n != 1 {
		return fmt.Errorf("Integration connection test is no longer pending")
	}
	return nil
}

// Missing capabilities are safe negative outcomes. They must not trigger a
// fallback call to a business operation or look like a rejected credential.
func unavailableProbe(c integrationsdk.Connection, id, code string) integrationsdk.ConnectionTestResult {
	return integrationsdk.ConnectionTestResult{Connection: c, Operation: connectionTestOperation,
		Receipt: integrationsdk.DeliveryReceipt{MessageID: id, Status: integrationsdk.DeliveryStatusFailed, ErrorCode: code}}
}
