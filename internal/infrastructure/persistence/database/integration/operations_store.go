package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-foundation/entityid"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	metadatasdk "github.com/domainry/domainry-metadata-sdk"
	"github.com/domainry/domainry-orm/query"
	"github.com/domainry/domainry-orm/sqlhost"
)

type OperationsStore struct {
	database         sqlhost.DBTX
	transactions     modulehost.Database
	dialect          modulehost.Dialect
	delivery         *DeliveryStore
	triggers         integrationsdk.TriggerSink
	definitions      metadatasdk.DefinitionStore
	subjectLifecycle *SubjectLifecyclePersistence
}

func NewOperationsStore(database modulehost.Database, dialect modulehost.Dialect, delivery *DeliveryStore, triggers integrationsdk.TriggerSink, definitions metadatasdk.DefinitionStore, subjectLifecycle ...*SubjectLifecyclePersistence) *OperationsStore {
	return &OperationsStore{database: database, transactions: database, dialect: dialect, delivery: delivery, triggers: triggers, definitions: definitions, subjectLifecycle: subjectLifecyclePersistence(subjectLifecycle)}
}

func (s *OperationsStore) Call(ctx context.Context, request integrationmodel.ProviderCallRequest) (integrationmodel.ProviderCallResult, error) {
	if err := request.ValidateContent(); err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	capturing, err := s.delivery.capture.Check(request.TenantID, request.ConnectionKey, request.ConnectorKey, "")
	if err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	request = freezeProviderContentRequest(request)
	if request.Source.RecordID != "" {
		if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, request.TenantID, subjectFenceReference{"resource", request.Source.ObjectKey, request.Source.RecordID}); err != nil {
			return integrationmodel.ProviderCallResult{}, err
		}
	}
	if request.ActorID != "" {
		if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, request.TenantID, subjectFenceReference{"subject", "", request.ActorID}); err != nil {
			return integrationmodel.ProviderCallResult{}, err
		}
	}
	release, err := s.delivery.capture.Lock(ctx)
	if err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	defer release()
	invocationID, err := operationInvocationID(request.TenantID, request.RequestID)
	if err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	if current, err := s.GetInvocation(ctx, request.TenantID, invocationID); err == nil {
		if s.delivery.capture != nil && (current.ConnectionKey != request.ConnectionKey || current.ConnectorKey != request.ConnectorKey || current.Operation != request.Operation) {
			return integrationmodel.ProviderCallResult{}, capture.ErrDenied
		}
		if !s.delivery.capture.Offline() && !sameGuardedProviderRequest(request, current) {
			return integrationmodel.ProviderCallResult{}, fmt.Errorf("Integration guarded invocation identity conflicts")
		}
		if current.Status == "succeeded" {
			if s.delivery.capture.Offline() {
				raw, err := s.delivery.replayScenario(ctx, request.TenantID, request.ConnectionKey, invocationID, request.Operation, request.Payload, scenarioActor(ctx, request))
				if err != nil {
					return integrationmodel.ProviderCallResult{}, err
				}
				return integrationmodel.ProviderCallResult{Invocation: current, Response: raw}, nil
			}
			if request.PersistenceMode == integrationmodel.ProviderCallPersistenceSensitive {
				return integrationmodel.ProviderCallResult{Invocation: current}, nil
			}
			return integrationmodel.ProviderCallResult{Invocation: current, Response: invocationResponse(current.Metadata)}, nil
		}
	}
	connection, err := s.delivery.connection(ctx, integrationmodel.DeliveryRequest{TenantID: request.TenantID, ConnectorKey: request.ConnectorKey, ConnectionKey: request.ConnectionKey})
	if err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	provider, ok := s.delivery.providers.Provider(connection.ConnectorKey, connection.ProviderKey)
	if !ok {
		return integrationmodel.ProviderCallResult{}, fmt.Errorf("Integration provider %s/%s is unavailable", connection.ConnectorKey, connection.ProviderKey)
	}
	descriptor := provider.Descriptor()
	operation, ok := providerOperation(descriptor, request.Operation)
	if !ok {
		return integrationmodel.ProviderCallResult{}, fmt.Errorf("Integration provider %s/%s does not implement operation %s", connection.ConnectorKey, connection.ProviderKey, request.Operation)
	}
	if operation.Mode != connector.ModeCall {
		return integrationmodel.ProviderCallResult{}, fmt.Errorf("Integration operation %s is not a synchronous call", request.Operation)
	}
	if !providerTargetMatches(request.ExpectedConnection, connection, operation) {
		return integrationmodel.ProviderCallResult{}, fmt.Errorf("Integration provider target changed before execution")
	}
	if expected := request.ReadExpectation; expected != nil {
		if expected.ConnectionUpdatedAt == "" || expected.ConnectionUpdatedAt != connection.UpdatedAt || expected.ProviderKey != connection.ProviderKey || expected.ContractSHA256 != operation.ContractSHA256 || operation.Reliability.Effect != connector.EffectRead {
			return integrationmodel.ProviderCallResult{}, fmt.Errorf("Integration account read target changed before execution")
		}
	}
	if err := s.delivery.capture.CheckOperation(connection.Key, operation.Key, string(operation.Mode), operation.ContractSHA256); err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	resolvedSecrets, err := s.delivery.resolveProviderSecrets(ctx, request.TenantID, connection.SecretRefs)
	if err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	if request.ExpectedConnection != nil {
		current, err := s.delivery.connection(ctx, integrationmodel.DeliveryRequest{TenantID: request.TenantID, ConnectorKey: request.ConnectorKey, ConnectionKey: request.ConnectionKey})
		if err != nil || !providerTargetMatches(request.ExpectedConnection, current, operation) {
			return integrationmodel.ProviderCallResult{}, fmt.Errorf("Integration provider target changed during preparation")
		}
	}
	deliveryRequest := integrationmodel.DeliveryRequest{MessageID: request.RequestID, DeduplicationKey: request.RequestID, TenantID: request.TenantID, ConnectorKey: request.ConnectorKey, ConnectionKey: request.ConnectionKey, Operation: request.Operation, Payload: request.Payload}
	var scope *capture.Scope
	if capturing {
		if err = s.delivery.ensureOfflineScenario(ctx, request.TenantID, connection.Key, connection.ConnectorKey, connection.ProviderKey); err != nil {
			return integrationmodel.ProviderCallResult{}, err
		}
		ctx, scope, err = s.delivery.capture.Begin(ctx, request.TenantID, connection.Key, connection.ConnectorKey, connection.ProviderKey, request.Operation, invocationID)
		if err != nil {
			return integrationmodel.ProviderCallResult{}, err
		}
		if scope.Scenario != nil {
			if err = s.delivery.loadScenario(ctx, scope, request.Payload, scenarioActor(ctx, request)); err != nil {
				return integrationmodel.ProviderCallResult{}, err
			}
			err = s.delivery.prepareInvocationWithMetadata(ctx, invocationID, deliveryRequest, connection, captureInvocationMetadata(scope, request))
		} else {
			meta, _ := json.Marshal(captureInvocationMetadata(scope, request))
			err = s.delivery.insertInvocation(ctx, invocationID, deliveryRequest, connection, meta)
		}
	} else {
		err = s.prepareProviderInvocation(ctx, invocationID, deliveryRequest, connection, request)
	}
	if err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	started := time.Now()
	callRequest := connector.CallRequest{
		ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey, OperationKey: request.Operation,
		ContractSHA256: operation.ContractSHA256, Mode: operation.Mode, Connection: connector.Connection{Key: connection.Key, TenantID: connection.TenantID, ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey, Name: "", Status: connection.Status, Config: connection.Config, SecretRefs: connection.SecretRefs},
		Payload: request.Payload, RequestRef: request.RequestID, Secrets: resolvedSecrets.Values,
		Principal: connector.Principal{UserID: request.ActorID, RoleKey: request.RoleKey, TenantID: request.TenantID, RequestID: request.RequestID, IsAuthenticated: strings.TrimSpace(request.ActorID) != ""},
	}
	if content := request.Content; content != nil {
		callRequest.Content, callRequest.ContentLength = bytes.NewReader(content.Data), int64(len(content.Data))
		callRequest.ContentSHA256, callRequest.ContentType = content.SHA256, content.ContentType
	}
	result, callErr := provider.Call(ctx, callRequest)
	callErr = s.delivery.persistProviderSecretUpdates(ctx, request.TenantID, connection.SecretRefs, resolvedSecrets.Versions, result.SecretUpdates, callErr)
	callErr = scope.Verify(callErr)
	status, errorText := "succeeded", ""
	if callErr != nil {
		status, errorText = "failed", callErr.Error()
	}
	metadataValue := map[string]any{"resource_health": result.ResourceHealth}
	responseRef := result.ResponseRef
	if capturing {
		metadataValue = captureInvocationMetadata(scope, request)
		responseRef = scope.Reference(callErr)
		if callErr != nil {
			errorText = "development capture failed"
		}
	} else if request.PersistenceMode == integrationmodel.ProviderCallPersistenceSensitive {
		metadataValue = sensitiveInvocationMetadata(request)
		responseRef = ""
		if callErr != nil {
			errorText = "sensitive provider call failed"
		}
	} else {
		metadataValue["request"] = json.RawMessage(request.Payload)
		metadataValue["response"] = json.RawMessage(result.Payload)
		metadataValue["kind"] = "operation-v1"
		metadataValue["actor_id"] = request.ActorID
		metadataValue["source"] = request.Source
	}
	if !capturing && storageOperation(connection.ConnectorKey, connection.ProviderKey, operation.Key) {
		code, _ := connector.ProviderErrorCodeOf(callErr)
		metadataValue[storageEvidenceKey] = storageEvidence{
			Target: storageTarget{
				Updated: connection.UpdatedAt, Credential: connection.credentialRevision,
				Provider: descriptor.ProviderRevision, Contract: operation.ContractSHA256,
			},
			Denied: code == "s3.http_403",
		}
	}
	metadata, _ := json.Marshal(metadataValue)
	completedAt := time.Now().UTC()
	update := query.NewUpdateBuilder(s.dialect, "_integration_invocations").Set("status", status).Set("duration_ms", time.Since(started).Milliseconds()).Set("response_ref", responseRef).Set("error", errorText).Set("metadata_json", string(metadata)).Set("updated_at", completedAt.UnixMilli())
	if scope != nil {
		update = update.Set("capture_expires_at", scope.ExpiresAt().UnixMilli())
	}
	statement, args, err := update.Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, request.TenantID, "_integration_invocations", invocationID), query.And(query.Equal("tenant_id", request.TenantID), query.Equal("invocation_id", invocationID)))).Build()
	if err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	tx, err := s.transactions.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	defer func() { _ = tx.Rollback() }()
	updated, err := tx.ExecContext(ctx, statement, args...)
	if err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	if affected, affectedErr := updated.RowsAffected(); affectedErr != nil {
		return integrationmodel.ProviderCallResult{}, affectedErr
	} else if affected != 1 {
		return integrationmodel.ProviderCallResult{}, fmt.Errorf("Integration invocation completion changed")
	}
	if scope != nil {
		if callErr == nil && scope.Scenario != nil {
			if request.PersistenceMode != integrationmodel.ProviderCallPersistenceSensitive {
				scope.Scenario.Reply = result.Payload
			}
			if err := s.delivery.commitScenario(ctx, tx, scope); err != nil {
				return integrationmodel.ProviderCallResult{}, err
			}
		}
		if err := ExpireCaptureSummaries(ctx, tx, s.dialect, s.delivery.capture, completedAt); err != nil {
			return integrationmodel.ProviderCallResult{}, err
		}
	}
	if code, ok := connector.ProviderErrorCodeOf(callErr); ok {
		if code == "google.http_429" {
			if err := recordGoogleHTTP429Foreground(ctx, tx, s.dialect, invocationID, completedAt); err != nil {
				return integrationmodel.ProviderCallResult{}, fmt.Errorf("record Integration foreground Google HTTP 429 event: %w", err)
			}
		}
		if isGoogleGmailRateLimitCode(code) {
			if err := recordGoogleGmailRateLimit(ctx, tx, s.dialect, code, invocationID, true, completedAt); err != nil {
				return integrationmodel.ProviderCallResult{}, fmt.Errorf("record Integration foreground Google Gmail rate-limit event: %w", err)
			}
		}
		if isFeishuRateLimitCode(code) {
			if err := recordFeishuRateLimit(ctx, tx, s.dialect, invocationID, true, completedAt); err != nil {
				return integrationmodel.ProviderCallResult{}, fmt.Errorf("record Integration foreground Feishu rate-limit event: %w", err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return integrationmodel.ProviderCallResult{}, err
	}
	invocation, readErr := s.GetInvocation(ctx, request.TenantID, invocationID)
	if readErr != nil {
		return integrationmodel.ProviderCallResult{}, readErr
	}
	if callErr != nil {
		return integrationmodel.ProviderCallResult{Invocation: invocation}, callErr
	}
	return integrationmodel.ProviderCallResult{Invocation: invocation, Response: append(json.RawMessage(nil), result.Payload...)}, nil
}

func (s *OperationsStore) prepareProviderInvocation(ctx context.Context, invocationID string, deliveryRequest integrationmodel.DeliveryRequest, connection deliveryConnection, request integrationmodel.ProviderCallRequest) error {
	if request.PersistenceMode != integrationmodel.ProviderCallPersistenceSensitive {
		return s.delivery.prepareInvocationWithMetadata(ctx, invocationID, deliveryRequest, connection, map[string]any{"kind": "operation-v1", "actor_id": request.ActorID, "source": request.Source, "message_id": request.RequestID, "payload": json.RawMessage(request.Payload)})
	}
	// Claim before external I/O using an insert-only identity. Failed, in-flight
	// or crash-interrupted sensitive requests cannot be reset to running: a
	// read can be billable, and its unavailable response cannot prove no work
	// occurred. A separately authorized new RequestID is an explicit new call.
	metadata, err := json.Marshal(sensitiveInvocationMetadata(request))
	if err != nil {
		return err
	}
	return s.delivery.insertInvocation(ctx, invocationID, deliveryRequest, connection, metadata)
}

func sensitiveInvocationMetadata(request integrationmodel.ProviderCallRequest) map[string]any {
	value := map[string]any{
		"kind":                "operation-v1",
		"actor_id":            request.ActorID,
		"source":              request.Source,
		"message_id":          request.RequestID,
		"payload_persistence": integrationmodel.ProviderCallPersistenceSensitive,
		"masked_destination":  strings.TrimSpace(request.MaskedDestination),
	}
	if identity := request.GuardedCallSHA256(); identity != "" {
		value[guardedCallIdentityKey] = identity
	}
	return value
}

func (s *OperationsStore) ListInvocations(ctx context.Context, filter integrationmodel.InvocationQuery) ([]integrationmodel.Invocation, error) {
	if strings.TrimSpace(filter.TenantID) == "" {
		return nil, fmt.Errorf("Integration invocation tenant is required")
	}
	where, err := scopedWhere(ctx, strings.TrimSpace(filter.TenantID), "", "")
	if err != nil {
		return nil, err
	}
	predicates := []query.Predicate{where}
	// Explicit management probes have their own history. Keep unfiltered
	// business invocation lists and health calculations independent of them.
	if strings.TrimSpace(filter.Operation) == "" {
		predicates = append(predicates, query.NotEqual("operation", connectionTestOperation))
	}
	for column, value := range map[string]string{"connector_key": filter.ConnectorKey, "connection_key": filter.ConnectionKey, "operation": filter.Operation, "status": filter.Status} {
		if value = strings.TrimSpace(value); value != "" {
			predicates = append(predicates, query.Equal(column, value))
		}
	}
	if createdFrom := strings.TrimSpace(filter.CreatedFrom); createdFrom != "" {
		predicates = append(predicates, query.GreaterThanOrEqual("created_at", timestampMillis(createdFrom)))
	}
	limit := filter.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_invocations").Columns(invocationColumns()...).Where(query.And(predicates...)).OrderBy(invocationOrder(strings.TrimSpace(filter.Operation))...).Limit(limit).Build()
	if err != nil {
		return nil, err
	}
	rows, err := s.database.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, fmt.Errorf("list Integration invocations: %w", err)
	}
	defer rows.Close()
	values := []integrationmodel.Invocation{}
	for rows.Next() {
		value, err := scanInvocation(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(filter.Operation) == connectionTestOperation {
		if err := s.projectProbeHistory(ctx, filter.TenantID, values); err != nil {
			return nil, err
		}
	}
	return values, nil
}

func (s *OperationsStore) GetInvocation(ctx context.Context, tenantID, id string) (integrationmodel.Invocation, error) {
	where, err := scopedWhere(ctx, strings.TrimSpace(tenantID), "", "", query.Equal("invocation_id", strings.TrimSpace(id)))
	if err != nil {
		return integrationmodel.Invocation{}, err
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_invocations").Columns(invocationColumns()...).Where(where).Build()
	if err != nil {
		return integrationmodel.Invocation{}, err
	}
	value, err := scanInvocation(s.database.QueryRowContext(ctx, statement, args...))
	if err == sql.ErrNoRows {
		return integrationmodel.Invocation{}, fmt.Errorf("Integration invocation %q was not found", id)
	}
	if err == nil && value.Operation == connectionTestOperation {
		err = s.projectProbeHistory(ctx, tenantID, []integrationmodel.Invocation{value})
	}
	return value, err
}

func invocationColumns() []string {
	return []string{"invocation_id", "tenant_id", "connector_key", "provider_key", "connection_key", "operation", "status", "duration_ms", "request_ref", "response_ref", "error", "event_id", "object_key", "record_id", "workflow_execution_id", "metadata_json", "created_at", "updated_at"}
}

func scanInvocation(row rowScanner) (integrationmodel.Invocation, error) {
	var value integrationmodel.Invocation
	var providerKey, connectionKey, requestRef, responseRef, errorText, eventID, objectKey, recordID, workflowID sql.NullString
	var metadataJSON string
	var createdAt, updatedAt int64
	err := row.Scan(&value.InvocationID, &value.TenantID, &value.ConnectorKey, &providerKey, &connectionKey, &value.Operation, &value.Status, &value.DurationMS, &requestRef, &responseRef, &errorText, &eventID, &objectKey, &recordID, &workflowID, &metadataJSON, &createdAt, &updatedAt)
	if err != nil {
		return value, err
	}
	value.ProviderKey, value.ConnectionKey, value.RequestRef, value.ResponseRef, value.Error = providerKey.String, connectionKey.String, requestRef.String, responseRef.String, errorText.String
	value.EventID, value.ObjectKey, value.RecordID, value.WorkflowExecutionID = eventID.String, objectKey.String, recordID.String, workflowID.String
	value.CreatedAt, value.UpdatedAt = timestampString(createdAt), timestampString(updatedAt)
	if strings.TrimSpace(metadataJSON) != "" {
		if err := json.Unmarshal([]byte(metadataJSON), &value.Metadata); err != nil {
			return value, fmt.Errorf("decode Integration invocation metadata: %w", err)
		}
	}
	delete(value.Metadata, storageEvidenceKey)
	value.Metadata = capture.ProjectEvidence(value.Metadata, time.Now())
	return value, nil
}

func operationInvocationID(tenantID, requestID string) (string, error) {
	return entityid.Derive("intinv", "integration.provider-call", tenantID, requestID)
}

func invocationResponse(metadata map[string]any) json.RawMessage {
	value, ok := metadata["response"]
	if !ok || value == nil {
		return nil
	}
	payload, _ := json.Marshal(value)
	return payload
}

// Retain only the opaque Runtime operation ID for authorized reverse lookup.
// Raw record IDs, actor claims and input parameters do not belong in captures.
func captureInvocationMetadata(scope *capture.Scope, request integrationmodel.ProviderCallRequest) map[string]any {
	metadata := scope.Metadata()
	if request.PersistenceMode != integrationmodel.ProviderCallPersistenceSensitive && scope.Operation != "test_connection" && scope.Operation != "send_security_email" && entityid.Validate("op", request.Source.ExecutionID) == nil {
		metadata["source"] = map[string]string{"execution_id": request.Source.ExecutionID}
	}
	return metadata
}
