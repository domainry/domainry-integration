package integration

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-foundation/entityid"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-orm/query"
)

func (s *OperationsStore) AcceptWebhook(ctx context.Context, request integrationmodel.WebhookRequest) (integrationmodel.WebhookReceipt, error) {
	connection, err := s.delivery.connection(ctx, integrationmodel.DeliveryRequest{TenantID: request.TenantID, ConnectorKey: request.ConnectorKey, ConnectionKey: request.ConnectionKey})
	if err != nil {
		return integrationmodel.WebhookReceipt{}, err
	}
	provider, ok := s.delivery.providers.Provider(connection.ConnectorKey, connection.ProviderKey)
	if !ok {
		return integrationmodel.WebhookReceipt{}, fmt.Errorf("Integration provider %s/%s is unavailable", connection.ConnectorKey, connection.ProviderKey)
	}
	verifier, ok := provider.(connector.WebhookVerifier)
	if !ok {
		return integrationmodel.WebhookReceipt{}, fmt.Errorf("Integration provider %s/%s does not support webhooks", connection.ConnectorKey, connection.ProviderKey)
	}
	var secrets map[string]string
	if s.delivery.capture.Offline() {
		if ctx.Value(localEventContext{}) != s {
			return integrationmodel.WebhookReceipt{}, fmt.Errorf("offline ingress requires a stored development event")
		}
	} else {
		secrets, err = s.delivery.secrets.ResolveSecretReferences(ctx, request.TenantID, connection.SecretRefs)
	}
	if err != nil {
		return integrationmodel.WebhookReceipt{}, err
	}
	verified, err := verifier.VerifyWebhook(ctx, connector.VerifyWebhookRequest{
		ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey,
		Connection: connector.Connection{Key: connection.Key, TenantID: connection.TenantID, ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey, Status: connection.Status, Config: connection.Config, SecretRefs: connection.SecretRefs},
		Headers:    request.Headers, Query: request.Query, Secrets: secrets, Body: append([]byte(nil), request.Body...), ReceivedAt: request.ReceivedAt,
	})
	if err != nil {
		return integrationmodel.WebhookReceipt{}, fmt.Errorf("verify Integration webhook: %w", err)
	}
	if err := s.delivery.capture.CheckEvent(connection.Key, verified.EventType); err != nil {
		return integrationmodel.WebhookReceipt{}, err
	}
	if verified.Security != nil && !verified.Security.SignatureVerified {
		return integrationmodel.WebhookReceipt{}, fmt.Errorf("Integration webhook signature is not verified")
	}
	if verified.Challenge != "" && strings.TrimSpace(verified.EventType) == "" {
		return integrationmodel.WebhookReceipt{Challenge: verified.Challenge, Format: verified.ChallengeFormat}, nil
	}
	if strings.TrimSpace(verified.EventType) == "" || strings.TrimSpace(verified.ExternalID) == "" || !json.Valid(verified.Payload) {
		return integrationmodel.WebhookReceipt{}, fmt.Errorf("Integration verified webhook event is incomplete")
	}
	ownerUserID, err := connectionOwnerUserID(ctx, s.database, s.dialect, request.TenantID, request.ConnectionKey)
	if err != nil {
		return integrationmodel.WebhookReceipt{}, err
	}
	// An offline binding is installation-owned. The reserved creator is
	// provenance, never an Identity account.
	if s.delivery.capture.Offline() && s.delivery.capture.Reserved(request.ConnectionKey) && ownerUserID == "manifest" {
		ownerUserID = ""
	}
	verified.Payload, err = integrationWebhookEventPayload(verified.Payload, request.ConnectorKey, request.ConnectionKey, ownerUserID)
	if err != nil {
		return integrationmodel.WebhookReceipt{}, err
	}
	if s.delivery.capture.Offline() {
		verified.Payload, err = s.attachDevelopmentLink(ctx, request, connection.ProviderKey, verified)
		if err != nil {
			return integrationmodel.WebhookReceipt{}, err
		}
	}
	if err = s.guardInboundSubject(ctx, request, connection.ProviderKey, verified); err != nil {
		return integrationmodel.WebhookReceipt{}, err
	}
	verified.Payload, err = verifiedInboundPayload(verified.Payload, verified.ExternalIdentity)
	if err != nil {
		return integrationmodel.WebhookReceipt{}, err
	}
	if verified.Security != nil && strings.TrimSpace(verified.Security.Nonce) != "" {
		if err := s.acceptWebhookNonce(ctx, request, verified.Security.Nonce); err != nil {
			return integrationmodel.WebhookReceipt{}, err
		}
	}
	event, _, err := s.acceptEvent(ctx, request, connection.ProviderKey, verified)
	if err != nil {
		return integrationmodel.WebhookReceipt{}, err
	}
	return integrationmodel.WebhookReceipt{Event: event, Challenge: verified.Challenge, Format: verified.ChallengeFormat}, nil
}

func (s *OperationsStore) acceptWebhookNonce(ctx context.Context, request integrationmodel.WebhookRequest, nonce string) error {
	nonce = scenarioHash("nonce", []byte(strings.TrimSpace(nonce)), request.ConnectionKey)
	now := request.ReceivedAt.UTC()
	statement, args, err := query.NewInsertBuilder(s.dialect, "_integration_webhook_nonces").Columns("tenant_id", "connector_key", "nonce", "request_timestamp", "created_at", "expires_at").Values(request.TenantID, request.ConnectorKey, nonce, now.UnixMilli(), now.UnixMilli(), now.Add(15*time.Minute).UnixMilli()).Build()
	if err != nil {
		return err
	}
	if _, err := s.database.ExecContext(ctx, statement, args...); err != nil {
		var existing string
		lookup, lookupArgs, lookupErr := query.NewSelectBuilder(s.dialect, "_integration_webhook_nonces").Columns("nonce").Where(query.And(query.Equal("tenant_id", request.TenantID), query.Equal("connector_key", request.ConnectorKey), query.Equal("nonce", nonce))).Limit(1).Build()
		if lookupErr == nil {
			lookupErr = s.database.QueryRowContext(ctx, lookup, lookupArgs...).Scan(&existing)
		}
		if lookupErr == nil && existing != "" {
			return nil
		}
		return fmt.Errorf("Integration webhook nonce was already used: %w", err)
	}
	return nil
}

func (s *OperationsStore) acceptEvent(ctx context.Context, request integrationmodel.WebhookRequest, providerKey string, verified connector.VerifiedWebhook) (integrationmodel.Event, bool, error) {
	id, err := entityid.Derive("intevt", "integration.webhook-event", request.TenantID, providerKey, request.ConnectionKey, verified.ExternalID)
	if err != nil {
		return integrationmodel.Event{}, false, err
	}
	if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, request.TenantID, subjectFenceReference{"row", "_integration_events", id}, subjectFenceReference{"connection", "", request.ConnectionKey}); err != nil {
		return integrationmodel.Event{}, false, err
	}
	if existing, err := s.GetEvent(ctx, request.TenantID, id); err == nil {
		return duplicateWebhookEvent(existing, request)
	}
	receipt := id
	// Bind identical signed envelopes to one ingress even if a signing secret was reused.
	if verified.Security != nil && verified.Security.SignatureVerified && !s.delivery.capture.Offline() {
		receipt = scenarioHash("signed-webhook", request.Body, verified.ExternalID)
	}
	now := request.ReceivedAt.UTC()
	statement, args, err := query.NewInsertBuilder(s.dialect, "_integration_events").Columns("event_id", "tenant_id", "provider", "connection_key", "receipt_hash", "event_type", "external_id", "status", "payload_json", "mapping_key", "target_type", "execution_json", "error", "attempt_count", "next_retry_at", "last_attempt_at", "lease_owner", "lease_expires_at", "fencing_token", "received_at", "updated_at").Values(id, request.TenantID, providerKey, request.ConnectionKey, receipt, verified.EventType, verified.ExternalID, "received", string(verified.Payload), "", "", "{}", nil, 0, int64(0), int64(0), "", int64(0), 0, now.UnixMilli(), now.UnixMilli()).Build()
	if err != nil {
		return integrationmodel.Event{}, false, err
	}
	if _, err := s.database.ExecContext(ctx, statement, args...); err != nil {
		if existing, readErr := s.GetEvent(ctx, request.TenantID, id); readErr == nil {
			return duplicateWebhookEvent(existing, request)
		}
		if receipt != id {
			check, params, e := query.NewSelectBuilder(s.dialect, "_integration_events").Columns("connection_key").Where(query.And(query.Equal("tenant_id", request.TenantID), query.Equal("provider", providerKey), query.Equal("receipt_hash", receipt))).Build()
			var key string
			if e == nil && s.database.QueryRowContext(ctx, check, params...).Scan(&key) == nil && key != request.ConnectionKey {
				return integrationmodel.Event{}, false, fmt.Errorf("Integration webhook event connection mismatch")
			}
		}
		return integrationmodel.Event{}, false, fmt.Errorf("accept Integration event: %w", err)
	}
	event, err := s.GetEvent(ctx, request.TenantID, id)
	event.ConnectorKey, event.ConnectionKey = request.ConnectorKey, request.ConnectionKey
	return event, true, err
}

// External IDs are unique per tenant, connection and provider. Never relabel an existing
// receipt with the incoming connection, including on a concurrent insert.
func duplicateWebhookEvent(event integrationmodel.Event, request integrationmodel.WebhookRequest) (integrationmodel.Event, bool, error) {
	var payload struct {
		Origin struct {
			Connector  string `json:"connector_key"`
			Connection string `json:"connection_key"`
		} `json:"_integration_context"`
	}
	if json.Unmarshal(event.Payload, &payload) != nil ||
		payload.Origin.Connector == "" || payload.Origin.Connection == "" ||
		payload.Origin.Connector != strings.TrimSpace(request.ConnectorKey) ||
		payload.Origin.Connection != strings.TrimSpace(request.ConnectionKey) {
		return integrationmodel.Event{}, false, fmt.Errorf("Integration webhook event connection mismatch")
	}
	event.ConnectorKey, event.ConnectionKey = payload.Origin.Connector, payload.Origin.Connection
	return event, false, nil
}

func (s *OperationsStore) ListEvents(ctx context.Context, filter integrationmodel.EventQuery) ([]integrationmodel.Event, error) {
	if strings.TrimSpace(filter.TenantID) == "" {
		return nil, fmt.Errorf("Integration event tenant is required")
	}
	where, err := scopedWhere(ctx, strings.TrimSpace(filter.TenantID), "", "")
	if err != nil {
		return nil, err
	}
	predicates := []query.Predicate{where}
	for column, value := range map[string]string{"provider": filter.Provider, "event_type": filter.EventType, "status": filter.Status} {
		if value = strings.TrimSpace(value); value != "" {
			predicates = append(predicates, query.Equal(column, value))
		}
	}
	limit := filter.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_events").Columns(eventColumns()...).Where(query.And(predicates...)).OrderBy(query.Descending("received_at")).Limit(limit).Build()
	if err != nil {
		return nil, err
	}
	rows, err := s.database.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, fmt.Errorf("list Integration events: %w", err)
	}
	defer rows.Close()
	values := []integrationmodel.Event{}
	for rows.Next() {
		value, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

func (s *OperationsStore) GetEvent(ctx context.Context, tenantID, id string) (integrationmodel.Event, error) {
	where, err := scopedWhere(ctx, strings.TrimSpace(tenantID), "", "", query.Equal("event_id", strings.TrimSpace(id)))
	if err != nil {
		return integrationmodel.Event{}, err
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_events").Columns(eventColumns()...).Where(where).Build()
	if err != nil {
		return integrationmodel.Event{}, err
	}
	value, err := scanEvent(s.database.QueryRowContext(ctx, statement, args...))
	if err == sql.ErrNoRows {
		return integrationmodel.Event{}, fmt.Errorf("Integration event %q was not found", id)
	}
	return value, err
}

func (s *OperationsStore) ReplayEvent(ctx context.Context, tenantID, id string) (integrationmodel.Event, error) {
	tenantID, id = strings.TrimSpace(tenantID), strings.TrimSpace(id)
	tx, err := s.transactions.BeginTx(ctx, nil)
	if err != nil {
		return integrationmodel.Event{}, err
	}
	defer func() { _ = tx.Rollback() }()
	where, err := scopedWhere(ctx, tenantID, "", "", query.Equal("event_id", id))
	if err != nil {
		return integrationmodel.Event{}, err
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_events").Columns(eventColumns()...).Where(where).Limit(1).Build()
	if err != nil {
		return integrationmodel.Event{}, err
	}
	event, err := scanEvent(tx.QueryRowContext(ctx, statement, args...))
	if err == sql.ErrNoRows {
		return event, fmt.Errorf("Integration event %q was not found", id)
	}
	if err != nil {
		return event, err
	}
	now := time.Now().UTC()
	statement, args, err = query.NewUpdateBuilder(s.dialect, "_integration_events").Set("status", "received").Set("error", "").Set("next_retry_at", int64(0)).Set("updated_at", now.UnixMilli()).Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, tenantID, "_integration_events", id), where)).Build()
	if err != nil {
		return event, err
	}
	result, err := tx.ExecContext(ctx, statement, args...)
	if err != nil {
		return event, err
	}
	if affected, _ := result.RowsAffected(); affected != 1 {
		return event, fmt.Errorf("Integration event %q changed during replay", id)
	}
	if err := tx.Commit(); err != nil {
		return event, err
	}
	event.Status, event.Error, event.NextRetryAt, event.UpdatedAt = "received", "", "", now.Format(time.RFC3339Nano)
	return s.processEvent(ctx, event, nil)
}

func eventColumns() []string {
	return []string{"event_id", "tenant_id", "provider", "event_type", "external_id", "status", "payload_json", "execution_json", "error", "attempt_count", "next_retry_at", "last_attempt_at", "received_at", "updated_at"}
}

func scanEvent(row rowScanner) (integrationmodel.Event, error) {
	var value integrationmodel.Event
	var errorText sql.NullString
	var payload, execution string
	var nextRetryAt, lastAttemptAt, receivedAt, updatedAt int64
	err := row.Scan(&value.EventID, &value.TenantID, &value.Provider, &value.EventType, &value.ExternalID, &value.Status, &payload, &execution, &errorText, &value.AttemptCount, &nextRetryAt, &lastAttemptAt, &receivedAt, &updatedAt)
	if err != nil {
		return value, err
	}
	value.Payload, value.Error = json.RawMessage(payload), errorText.String
	value.NextRetryAt, value.LastAttemptAt, value.ReceivedAt, value.UpdatedAt = timestampString(nextRetryAt), timestampString(lastAttemptAt), timestampString(receivedAt), timestampString(updatedAt)
	if strings.TrimSpace(execution) != "" && strings.TrimSpace(execution) != "{}" {
		var receipt integrationmodel.RuntimeExecutionReceipt
		if err := unmarshalRuntimeExecutionReceipt([]byte(execution), &receipt); err != nil {
			return value, fmt.Errorf("decode Integration event execution receipt: %w", err)
		}
		value.Execution = &receipt
	}
	return value, nil
}

func (s *OperationsStore) processEvent(ctx context.Context, event integrationmodel.Event, external *connector.WebhookExternalIdentity) (integrationmodel.Event, error) {
	mapping, found, err := s.eventMapping(ctx, event)
	if err != nil {
		return event, err
	}
	if !found {
		return s.updateEventStatus(ctx, event, "ignored", "")
	}
	if s.triggers == nil {
		event, _ = s.updateEventStatus(ctx, event, "failed", "runtime_trigger_unavailable")
		return event, fmt.Errorf("Integration Runtime TriggerSink is unavailable")
	}
	payload := map[string]any{}
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return event, err
	}
	if err := validateIntegrationEventPayload(mapping, payload); err != nil {
		event, _ = s.updateEventStatus(ctx, event, "failed", err.Error())
		return event, err
	}
	inputPaths := mapping.ActionInput
	if mapping.TargetType == "workflow" {
		inputPaths = mapping.WorkflowInput
	} else if mapping.TargetType == "automation" {
		inputPaths = mapping.AutomationInput
	} else if mapping.TargetType == "agent_task" {
		inputPaths = mapping.AgentInput
	}
	input := map[string]any{}
	for key, path := range inputPaths {
		if value, ok := integrationPayloadPath(payload, path); ok {
			input[key] = value
		}
	}
	for key, value := range mapping.Payload {
		input[key] = value
	}
	if mapping.TargetType == "workflow" {
		input["integration_event_id"], input["integration_provider"] = event.EventID, event.Provider
		input["integration_event_type"], input["integration_external_id"] = event.EventType, event.ExternalID
		input["integration_mapping_key"] = mapping.Key
	}
	objectKey := strings.TrimSpace(mapping.ObjectKey)
	if objectKey == "" && strings.TrimSpace(mapping.ObjectKeyPath) != "" {
		if value, ok := integrationPayloadPath(payload, mapping.ObjectKeyPath); ok {
			objectKey = strings.TrimSpace(fmt.Sprint(value))
		}
	}
	recordID := strings.TrimSpace(mapping.RecordID)
	if recordID == "" && strings.TrimSpace(mapping.RecordIDPath) != "" {
		if value, ok := integrationPayloadPath(payload, mapping.RecordIDPath); ok {
			recordID = strings.TrimSpace(fmt.Sprint(value))
		}
	}
	if linked, ok := integrationPayloadPath(payload, "_integration_context.linked_record"); ok {
		recordID = fmt.Sprint(linked)
	} else if mapping.ResourceKind != "" {
		target, err := s.delivery.lookupResource(ctx, s.database, event.TenantID, mapping.ConnectionKey, resourceHash(event.Provider, mapping.ResourceKind, recordID))
		if err != nil {
			return event, err
		}
		if target.Status != "active" || target.Object != objectKey {
			return s.updateEventStatus(ctx, event, "awaiting_resource", "resource_link_pending")
		}
		if target.Parent != "" {
			parent, e := s.delivery.lookupResource(ctx, s.database, event.TenantID, mapping.ConnectionKey, target.Parent)
			if e != nil {
				return event, e
			}
			if parent.Status != "active" || parent.Record != target.Record || parent.Object != target.Object {
				return s.updateEventStatus(ctx, event, "awaiting_resource", "resource_parent_pending")
			}
		}
		recordID = target.Record
	}
	actionKey := strings.TrimSpace(mapping.ActionKey)
	if actionKey == "" && strings.TrimSpace(mapping.ActionKeyPath) != "" {
		if value, ok := integrationPayloadPath(payload, mapping.ActionKeyPath); ok {
			actionKey = strings.TrimSpace(fmt.Sprint(value))
		}
	}
	relatedTaskID := strings.TrimSpace(mapping.RelatedTaskID)
	if relatedTaskID == "" && strings.TrimSpace(mapping.RelatedTaskIDPath) != "" {
		if value, ok := integrationPayloadPath(payload, mapping.RelatedTaskIDPath); ok {
			relatedTaskID = strings.TrimSpace(fmt.Sprint(value))
		}
	}
	principal := integrationsdk.TriggerPrincipal{}
	if value, ok := integrationPayloadPath(payload, "_integration_context.owner_user_id"); ok {
		principal.OwnerUserID = strings.TrimSpace(fmt.Sprint(value))
		// Revalidate installation ownership on a saved event as well as at intake.
		if policy := s.delivery.capture; policy.Offline() && principal.OwnerUserID == "manifest" && policy.TenantID() == event.TenantID && policy.Reserved(mapping.ConnectionKey) {
			key, ok := integrationPayloadPath(payload, "_integration_context.connection_key")
			if ok && key == mapping.ConnectionKey {
				principal.OwnerUserID = ""
			}
		}
	}
	identityProvider, identitySubject, identityName := strings.TrimSpace(mapping.ExternalIdentity.Provider), "", ""
	if identityProvider == "" {
		identityProvider = event.Provider
	}
	if external != nil {
		identitySubject, identityName = strings.TrimSpace(external.Subject), strings.TrimSpace(external.Name)
	}
	if identitySubject == "" {
		if value, ok := integrationPayloadPath(payload, "_integration_context.verified_external_subject"); ok {
			identitySubject = strings.TrimSpace(fmt.Sprint(value))
		}
	}
	if identityName == "" {
		if value, ok := integrationPayloadPath(payload, "_integration_context.verified_external_name"); ok {
			identityName = strings.TrimSpace(fmt.Sprint(value))
		}
	}
	if identitySubject == "" && strings.TrimSpace(mapping.ExternalIdentity.SubjectPath) != "" {
		if value, ok := integrationPayloadPath(payload, mapping.ExternalIdentity.SubjectPath); ok {
			identitySubject = strings.TrimSpace(fmt.Sprint(value))
		}
	}
	if identityName == "" && strings.TrimSpace(mapping.ExternalIdentity.NamePath) != "" {
		if value, ok := integrationPayloadPath(payload, mapping.ExternalIdentity.NamePath); ok {
			identityName = strings.TrimSpace(fmt.Sprint(value))
		}
	}
	if identitySubject != "" {
		principal.ExternalName = identityName
		if identity, ok := s.resolveExternalIdentity(ctx, event.TenantID, identityProvider, identitySubject); ok {
			principal.ActorID, principal.RoleKey = identity.ActorID, identity.RoleKey
			principal.OwnerUserID = ""
		} else if strings.TrimSpace(mapping.ExternalIdentity.SubjectPath) != "" || mapping.ExternalIdentity.OnUnmapped != "" {
			err := fmt.Errorf("Integration external identity %s/%s is unmapped", identityProvider, identitySubject)
			event, _ = s.updateEventStatus(ctx, event, "failed", err.Error())
			return event, err
		}
	}
	if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, event.TenantID, subjectFenceReference{"row", "_integration_events", event.EventID}, subjectFenceReference{"subject", "", principal.ActorID}); err != nil {
		return event, err
	}
	receipt, triggerErr := s.triggers.Trigger(ctx, integrationsdk.TriggerRequest{
		EventID: event.EventID, TenantID: event.TenantID, MappingKey: mapping.Key, MappingRevision: integrationEventMappingRevision(mapping), IdempotencyKey: event.EventID + ":" + mapping.Key,
		Source: integrationsdk.TriggerSource{Provider: event.Provider, EventType: event.EventType, ExternalID: event.ExternalID, ReceivedAt: event.ReceivedAt},
		Target: integrationsdk.TriggerTarget{
			Type: mapping.TargetType, WorkflowKey: mapping.WorkflowKey, AutomationRuleKey: mapping.AutomationRuleKey, ObjectKey: objectKey, RecordID: recordID, ActionKey: actionKey,
			AgentID: mapping.AgentID, ConversationID: mapping.ConversationID, AgentTaskMode: mapping.AgentTaskMode, RelatedTaskID: relatedTaskID, Input: input,
		}, Principal: principal,
	})
	if triggerErr != nil {
		if strings.TrimSpace(receipt.EventID) == "" {
			receipt.EventID = event.EventID
		}
		if strings.TrimSpace(receipt.MappingKey) == "" {
			receipt.MappingKey = mapping.Key
		}
		if strings.TrimSpace(receipt.TargetType) == "" {
			receipt.TargetType = mapping.TargetType
		}
		if strings.TrimSpace(receipt.Status) == "" {
			receipt.Status = "failed"
		}
		if strings.TrimSpace(receipt.ErrorCode) == "" {
			receipt.ErrorCode = "runtime_trigger_failed"
		}
		if err := s.persistExecutionReceipt(ctx, event, mapping, receipt); err != nil {
			return event, err
		}
		event, _ = s.updateEventStatus(ctx, event, "failed", triggerErr.Error())
		return event, triggerErr
	}
	if err := s.persistExecutionReceipt(ctx, event, mapping, receipt); err != nil {
		return event, err
	}
	event, err = s.updateEventStatus(ctx, event, "processed", "")
	if err == nil {
		event.Execution = &integrationmodel.RuntimeExecutionReceipt{EventID: receipt.EventID, MappingKey: receipt.MappingKey, ExecutionID: receipt.ExecutionID, TargetType: receipt.TargetType, Status: receipt.Status, ErrorCode: receipt.ErrorCode, CompletedAt: receipt.CompletedAt}
	}
	return event, err
}

func integrationEventMappingRevision(mapping integrationmodel.EventMappingRequirement) string {
	raw, _ := json.Marshal(mapping)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func (s *OperationsStore) eventMapping(ctx context.Context, event integrationmodel.Event) (integrationmodel.EventMappingRequirement, bool, error) {
	mappings, err := listEventMappingDefinitions(ctx, s.definitions, event.TenantID)
	if err != nil {
		return integrationmodel.EventMappingRequirement{}, false, err
	}
	for _, mapping := range mappings {
		if !eventMappingMatches(mapping, event) {
			continue
		}
		return mapping, true, nil
	}
	return integrationmodel.EventMappingRequirement{}, false, nil
}

func (s *OperationsStore) updateEventStatus(ctx context.Context, event integrationmodel.Event, status, errorText string) (integrationmodel.Event, error) {
	now := time.Now().UTC()
	builder := s.eventStatusMutation(event, status, errorText, now)
	where, err := scopedWhere(ctx, event.TenantID, "", "", query.Equal("event_id", event.EventID))
	if err != nil {
		return event, err
	}
	statement, args, err := builder.Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, event.TenantID, "_integration_events", event.EventID), where)).Build()
	if err != nil {
		return event, err
	}
	if _, err := s.database.ExecContext(ctx, statement, args...); err != nil {
		return event, err
	}
	return s.GetEvent(ctx, event.TenantID, event.EventID)
}

func (s *OperationsStore) eventStatusMutation(event integrationmodel.Event, status, errorText string, now time.Time) *query.UpdateBuilder {
	finalStatus := status
	attempt := event.AttemptCount
	nextRetryAt := int64(0)
	// A link may commit between lookup and parking. Poll again as a backstop
	// without consuming delivery attempts; normal wakeup is transactional.
	if status == "awaiting_resource" {
		nextRetryAt = now.Add(time.Minute).UnixMilli()
	}
	if status == "failed" {
		attempt++
		if attempt >= 5 {
			finalStatus = "dead_letter"
		} else {
			nextRetryAt = now.Add(integrationEventRetryDelay(attempt)).UnixMilli()
		}
	}
	builder := query.NewUpdateBuilder(s.dialect, "_integration_events").Set("status", finalStatus).Set("error", errorText).Set("last_attempt_at", now.UnixMilli()).Set("lease_owner", "").Set("lease_expires_at", int64(0)).Set("updated_at", now.UnixMilli()).Set("next_retry_at", nextRetryAt)
	if status == "failed" {
		builder = builder.Set("attempt_count", attempt)
	}
	return builder
}

func integrationEventRetryDelay(attempt int) time.Duration {
	switch attempt {
	case 0, 1:
		return time.Minute
	case 2:
		return 5 * time.Minute
	case 3:
		return 15 * time.Minute
	default:
		return time.Hour
	}
}

func (s *OperationsStore) persistExecutionReceipt(ctx context.Context, event integrationmodel.Event, mapping integrationmodel.EventMappingRequirement, receipt integrationsdk.RuntimeExecutionReceipt) error {
	payload, err := marshalRuntimeExecutionReceipt(receipt)
	if err != nil {
		return err
	}
	now := time.Now().UTC().UnixMilli()
	where, err := scopedWhere(ctx, event.TenantID, "", "", query.Equal("event_id", event.EventID))
	if err != nil {
		return err
	}
	statement, values, err := query.NewUpdateBuilder(s.dialect, "_integration_events").Set("mapping_key", mapping.Key).Set("target_type", mapping.TargetType).Set("execution_json", string(payload)).Set("updated_at", now).Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, event.TenantID, "_integration_events", event.EventID), where)).Build()
	if err != nil {
		return err
	}
	result, err := s.database.ExecContext(ctx, statement, values...)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return fmt.Errorf("Integration event %q changed before execution receipt persistence", event.EventID)
	}
	return nil
}

type persistedRuntimeExecutionReceipt struct {
	EventID     string `json:"event_id"`
	MappingKey  string `json:"mapping_key"`
	ExecutionID string `json:"execution_id"`
	TargetType  string `json:"target_type"`
	Status      string `json:"status"`
	ErrorCode   string `json:"error_code,omitempty"`
	CompletedAt int64  `json:"completed_at"`
}

func marshalRuntimeExecutionReceipt(value integrationsdk.RuntimeExecutionReceipt) ([]byte, error) {
	completedAt := int64(0)
	if strings.TrimSpace(value.CompletedAt) != "" {
		parsed, err := time.Parse(time.RFC3339Nano, value.CompletedAt)
		if err != nil {
			return nil, fmt.Errorf("parse Integration execution receipt completed_at: %w", err)
		}
		completedAt = parsed.UTC().UnixMilli()
	}
	return json.Marshal(persistedRuntimeExecutionReceipt{EventID: value.EventID, MappingKey: value.MappingKey, ExecutionID: value.ExecutionID, TargetType: value.TargetType, Status: value.Status, ErrorCode: value.ErrorCode, CompletedAt: completedAt})
}

func unmarshalRuntimeExecutionReceipt(raw []byte, value *integrationmodel.RuntimeExecutionReceipt) error {
	var stored persistedRuntimeExecutionReceipt
	if err := json.Unmarshal(raw, &stored); err != nil {
		return err
	}
	completedAt := ""
	if stored.CompletedAt != 0 {
		completedAt = time.UnixMilli(stored.CompletedAt).UTC().Format(time.RFC3339Nano)
	}
	*value = integrationmodel.RuntimeExecutionReceipt{EventID: stored.EventID, MappingKey: stored.MappingKey, ExecutionID: stored.ExecutionID, TargetType: stored.TargetType, Status: stored.Status, ErrorCode: stored.ErrorCode, CompletedAt: completedAt}
	return nil
}

func (s *OperationsStore) resolveExternalIdentity(ctx context.Context, tenantID, provider, subject string) (integrationsdk.ExternalIdentity, bool) {
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_external_identities").Columns("identity_key", "tenant_id", "provider", "external_subject", "actor_id", "role_key", "status").Where(query.And(query.Equal("tenant_id", tenantID), query.Equal("provider", provider), query.Equal("external_subject", subject), query.Equal("status", "active"))).Build()
	if err != nil {
		return integrationsdk.ExternalIdentity{}, false
	}
	var value integrationsdk.ExternalIdentity
	if s.database.QueryRowContext(ctx, statement, args...).Scan(&value.Key, &value.TenantID, &value.Provider, &value.ExternalSubject, &value.ActorID, &value.RoleKey, &value.Status) != nil {
		return integrationsdk.ExternalIdentity{}, false
	}
	return value, true
}

func integrationPayloadPath(payload map[string]any, path string) (any, bool) {
	var current any = payload
	for _, segment := range strings.Split(strings.TrimSpace(path), ".") {
		// Select a unique form answer by its stable key. Field order can change.
		if list, ok := current.([]any); ok && strings.HasPrefix(segment, "@") && len(segment) > 1 {
			var found map[string]any
			for _, item := range list {
				row, _ := item.(map[string]any)
				if row["key"] == segment[1:] {
					if found != nil {
						return nil, false
					}
					found = row
				}
			}
			if found == nil {
				return nil, false
			}
			current = found
			continue
		}
		object, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = object[segment]
		if !ok {
			return nil, false
		}
	}
	return current, true
}

func integrationWebhookEventPayload(raw json.RawMessage, connectorKey, connectionKey, ownerUserID string) (json.RawMessage, error) {
	payload := map[string]any{}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("Integration webhook event payload must be a JSON object: %w", err)
	}
	contextValue := map[string]any{}
	contextValue["connector_key"], contextValue["connection_key"] = strings.TrimSpace(connectorKey), strings.TrimSpace(connectionKey)
	if ownerUserID = strings.TrimSpace(ownerUserID); ownerUserID != "" {
		contextValue["owner_user_id"] = ownerUserID
	}
	payload["_integration_context"] = contextValue
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode Integration webhook event payload: %w", err)
	}
	return encoded, nil
}

func validateIntegrationEventPayload(mapping integrationmodel.EventMappingRequirement, payload map[string]any) error {
	for _, field := range mapping.EventFields {
		value, present := integrationPayloadPath(payload, field.Path)
		if !present {
			if field.Required {
				return fmt.Errorf("Integration event field %q is required", field.Path)
			}
			continue
		}
		if !integrationEventValueMatchesType(value, field.Type) {
			return fmt.Errorf("Integration event field %q must be %s", field.Path, field.Type)
		}
		if len(field.Options) != 0 {
			matched := false
			for _, option := range field.Options {
				matched = matched || strings.TrimSpace(fmt.Sprint(value)) == strings.TrimSpace(option)
			}
			if !matched {
				return fmt.Errorf("Integration event field %q has unsupported value", field.Path)
			}
		}
	}
	return nil
}

func integrationEventValueMatchesType(value any, valueType string) bool {
	switch strings.TrimSpace(strings.ToLower(valueType)) {
	case "text", "string", "email", "url", "date", "datetime", "relation", "user":
		_, ok := value.(string)
		return ok
	case "number", "decimal", "currency", "percent":
		switch value.(type) {
		case float64, float32, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, json.Number:
			return true
		default:
			return false
		}
	case "integer":
		number, ok := value.(float64)
		return ok && number == float64(int64(number))
	case "boolean", "bool":
		_, ok := value.(bool)
		return ok
	case "object", "map":
		_, ok := value.(map[string]any)
		return ok
	case "array", "list":
		_, ok := value.([]any)
		return ok
	default:
		return false
	}
}
