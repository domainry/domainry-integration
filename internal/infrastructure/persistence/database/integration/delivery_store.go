package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-foundation/entityid"
	sdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	"github.com/domainry/domainry-orm/query"
)

type DeliveryStore struct {
	capture          *capture.Policy
	database         modulehost.Database
	dialect          modulehost.Dialect
	providers        modulehost.ProviderRegistry
	secrets          SecretReferenceResolver
	webPush          *WebPushSubscriptionStore
	subjectLifecycle *SubjectLifecyclePersistence
}

type SecretReferenceResolver interface {
	ResolveSecretReferences(context.Context, string, map[string]string) (map[string]string, error)
}

type providerSecretVersion struct {
	SecretKey, Fingerprint, UpdatedAt string
}

type resolvedProviderSecrets struct {
	Values   map[string]string
	Versions map[string]providerSecretVersion
}

type SecretSnapshotResolver interface {
	ResolveSecretReferencesSnapshot(context.Context, string, map[string]string) (resolvedProviderSecrets, error)
}

type SecretUpdateWriter interface {
	ApplySecretUpdates(context.Context, string, map[string]string, map[string]string) error
}

type ConditionalSecretUpdateWriter interface {
	ApplySecretUpdatesIfCurrent(context.Context, string, map[string]string, map[string]providerSecretVersion, map[string]string) error
}

func NewDeliveryStore(database modulehost.Database, dialect modulehost.Dialect, providers modulehost.ProviderRegistry, secrets SecretReferenceResolver, webPush ...*WebPushSubscriptionStore) *DeliveryStore {
	store := &DeliveryStore{database: database, dialect: dialect, providers: providers, secrets: secrets, subjectLifecycle: NewSubjectLifecyclePersistence()}
	if len(webPush) != 0 {
		store.webPush = webPush[0]
	}
	return store
}

type deliveryConnection struct {
	Key, TenantID, ConnectorKey, ProviderKey, Status string
	UpdatedAt                                        string
	credentialRevision                               string
	Config                                           map[string]any
	SecretRefs                                       map[string]string
}

func (s *DeliveryStore) Accept(ctx context.Context, request integrationmodel.DeliveryRequest) (integrationmodel.DeliveryReceipt, error) {
	if request.Operation == sdk.ResourceLinkOperation {
		return s.commitResource(ctx, request)
	}
	capturing, err := s.capture.Check(request.TenantID, request.ConnectionKey, request.ConnectorKey, "")
	if err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	release, err := s.capture.Lock(ctx)
	if err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	defer release()
	id, err := deliveryInvocationID(request.MessageID)
	if err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	if receipt, found, err := s.receipt(ctx, request.MessageID, id, &request); err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	} else if found && receipt.Status == "succeeded" {
		if s.capture.Offline() {
			if _, err := s.replayScenario(ctx, request.TenantID, request.ConnectionKey, id, request.Operation, request.Payload, ""); err != nil {
				return integrationmodel.DeliveryReceipt{}, err
			}
		}
		return receipt, nil
	}
	connection, err := s.connection(ctx, request)
	if err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	provider, ok := s.providers.Provider(connection.ConnectorKey, connection.ProviderKey)
	if !ok {
		return integrationmodel.DeliveryReceipt{}, fmt.Errorf("Integration provider %s/%s is unavailable", connection.ConnectorKey, connection.ProviderKey)
	}
	operation, ok := providerOperation(provider.Descriptor(), request.Operation)
	if !ok {
		return integrationmodel.DeliveryReceipt{}, fmt.Errorf("Integration provider %s/%s does not implement operation %s", connection.ConnectorKey, connection.ProviderKey, request.Operation)
	}
	if err := s.capture.CheckOperation(connection.Key, operation.Key, string(operation.Mode), operation.ContractSHA256); err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	resolvedSecrets, err := s.resolveProviderSecrets(ctx, request.TenantID, connection.SecretRefs)
	if err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	providerPayload := request.Payload
	if !s.capture.Offline() && request.ConnectorKey == "notification" && request.Operation == "send" {
		providerPayload, err = s.hydrateWebPushPayload(ctx, request.TenantID, request.Payload)
		if err != nil {
			return integrationmodel.DeliveryReceipt{}, err
		}
	}
	var scope *capture.Scope
	if capturing {
		if err = s.ensureOfflineScenario(ctx, request.TenantID, connection.Key, connection.ConnectorKey, connection.ProviderKey); err != nil {
			return integrationmodel.DeliveryReceipt{}, err
		}
		ctx, scope, err = s.capture.Begin(ctx, request.TenantID, connection.Key, connection.ConnectorKey, connection.ProviderKey, request.Operation, id)
		if err != nil {
			return integrationmodel.DeliveryReceipt{}, err
		}
		if err = s.loadScenario(ctx, scope, request.Payload, ""); err != nil {
			return integrationmodel.DeliveryReceipt{}, err
		}
		err = s.prepareInvocationWithMetadata(ctx, id, request, connection, scope.Metadata())
	} else {
		err = s.prepareInvocation(ctx, id, request, connection)
	}
	if err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	result, callErr := provider.Call(ctx, connector.CallRequest{
		ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey, OperationKey: request.Operation,
		ContractSHA256: operation.ContractSHA256, Mode: operation.Mode, Payload: providerPayload,
		RequestRef: request.MessageID, Delivery: true, Secrets: resolvedSecrets.Values,
		Connection: connector.Connection{Key: connection.Key, TenantID: connection.TenantID, ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey, Status: connection.Status, Config: connection.Config, SecretRefs: connection.SecretRefs},
		Principal:  connector.Principal{TenantID: request.TenantID, RequestID: request.MessageID, IsAuthenticated: true},
	})
	callErr = s.persistProviderSecretUpdates(ctx, request.TenantID, connection.SecretRefs, resolvedSecrets.Versions, result.SecretUpdates, callErr)
	callErr = scope.Verify(callErr)
	status, errorText := "succeeded", ""
	if callErr != nil {
		status, errorText = "failed", callErr.Error()
	}
	if capturing {
		result.ResponseRef = scope.Reference(callErr)
		if callErr != nil {
			errorText = "development capture failed"
		}
	}
	if err := s.finishInvocationWithProviderError(ctx, request.TenantID, id, status, result.ResponseRef, errorText, callErr, scope); err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	receipt := integrationmodel.DeliveryReceipt{MessageID: request.MessageID, InvocationID: id, Status: status, ResultRef: result.ResponseRef}
	if callErr != nil {
		receipt.ErrorCode = "provider_call_failed"
		return receipt, callErr
	}
	return receipt, nil
}

func (s *DeliveryStore) hydrateWebPushPayload(ctx context.Context, tenantID string, payload json.RawMessage) (json.RawMessage, error) {
	if s.webPush == nil {
		return nil, fmt.Errorf("Integration Web Push subscription store is unavailable")
	}
	var value map[string]any
	if err := json.Unmarshal(payload, &value); err != nil {
		return nil, fmt.Errorf("decode Web Push delivery payload: %w", err)
	}
	id := strings.TrimSpace(fmt.Sprint(value["subscription_id"]))
	material, found, err := s.webPush.material(ctx, tenantID, id)
	if err != nil {
		return nil, err
	}
	if !found || material.Status != "active" || material.Endpoint == "" {
		return nil, fmt.Errorf("Integration Web Push subscription is unavailable")
	}
	if material.ExpiresAt != "" {
		if expires, parseErr := time.Parse(time.RFC3339, material.ExpiresAt); parseErr == nil && !expires.After(time.Now().UTC()) {
			return nil, fmt.Errorf("Integration Web Push subscription is expired")
		}
	}
	value["endpoint"], value["p256dh"], value["auth"] = material.Endpoint, material.P256DH, material.Auth
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("encode Web Push delivery payload: %w", err)
	}
	return encoded, nil
}

func (s *DeliveryStore) Query(ctx context.Context, messageID string) (integrationmodel.DeliveryReceipt, error) {
	messageID = strings.TrimSpace(messageID)
	if messageID == "" {
		return integrationmodel.DeliveryReceipt{}, fmt.Errorf("Integration delivery message ID is required")
	}
	id, err := deliveryInvocationID(messageID)
	if err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	receipt, found, err := s.receipt(ctx, messageID, id, nil)
	if err != nil {
		return integrationmodel.DeliveryReceipt{}, err
	}
	if !found {
		return integrationmodel.DeliveryReceipt{}, fmt.Errorf("Integration delivery %q was not found", messageID)
	}
	return receipt, nil
}

func (s *DeliveryStore) connection(ctx context.Context, request integrationmodel.DeliveryRequest) (deliveryConnection, error) {
	predicates := []query.Predicate{query.Equal("tenant_id", request.TenantID), query.Equal("connector_key", request.ConnectorKey), query.Equal("status", "active")}
	if request.ConnectionKey != "" {
		predicates = append(predicates, query.Equal("connection_key", request.ConnectionKey))
	}
	queryValue, args, err := query.NewSelectBuilder(s.dialect, "_integration_connections").Columns("connection_key", "tenant_id", "connector_key", "provider_key", "status", "config_json", "secret_refs_json", "updated_at", "credential_revision").Where(query.And(predicates...)).OrderBy(query.Ascending("connection_key")).Limit(2).Build()
	if err != nil {
		return deliveryConnection{}, err
	}
	rows, err := s.database.QueryContext(ctx, queryValue, args...)
	if err != nil {
		return deliveryConnection{}, fmt.Errorf("query Integration delivery connection: %w", err)
	}
	defer rows.Close()
	values := []deliveryConnection{}
	for rows.Next() {
		var value deliveryConnection
		var configJSON, refsJSON string
		var updatedAt int64
		var revision sql.NullString
		if err := rows.Scan(&value.Key, &value.TenantID, &value.ConnectorKey, &value.ProviderKey, &value.Status, &configJSON, &refsJSON, &updatedAt, &revision); err != nil {
			return deliveryConnection{}, err
		}
		value.credentialRevision = revision.String
		value.UpdatedAt = timestampString(updatedAt)
		if err := json.Unmarshal([]byte(configJSON), &value.Config); err != nil {
			return deliveryConnection{}, err
		}
		if err := json.Unmarshal([]byte(refsJSON), &value.SecretRefs); err != nil {
			return deliveryConnection{}, err
		}
		values = append(values, value)
	}
	if len(values) == 0 {
		return deliveryConnection{}, fmt.Errorf("active Integration connection for connector %q was not found", request.ConnectorKey)
	}
	if len(values) > 1 && request.ConnectionKey == "" {
		return deliveryConnection{}, fmt.Errorf("Integration connector %q requires an explicit connection", request.ConnectorKey)
	}
	v := values[0]
	enabled, err := s.capture.Check(request.TenantID, v.Key, v.ConnectorKey, v.ProviderKey)
	if err != nil {
		return deliveryConnection{}, err
	}
	if enabled {
		if request.ConnectionKey == "" {
			return deliveryConnection{}, capture.ErrDenied
		}
		if err := s.capture.ValidateTarget(v.ConnectorKey, v.Config, len(v.SecretRefs)); err != nil {
			return deliveryConnection{}, err
		}
	} else if err := capture.RejectReservedDestination(v.ConnectorKey, v.Config); err != nil {
		return deliveryConnection{}, err
	}
	return v, rows.Err()
}

func (s *DeliveryStore) prepareInvocation(ctx context.Context, id string, request integrationmodel.DeliveryRequest, connection deliveryConnection) error {
	metadata := map[string]any{"message_id": request.MessageID, "deduplication_key": request.DeduplicationKey, "payload": json.RawMessage(request.Payload)}
	return s.prepareInvocationWithMetadata(ctx, id, request, connection, metadata)
}

func (s *DeliveryStore) prepareInvocationWithMetadata(ctx context.Context, id string, request integrationmodel.DeliveryRequest, connection deliveryConnection, metadataValue map[string]any) error {
	if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, request.TenantID, subjectFenceReference{"connection", "", connection.Key}, subjectFenceReference{"message", "", request.MessageID}, subjectFenceReference{"row", "_integration_invocations", id}); err != nil {
		return err
	}
	now := time.Now().UTC().UnixMilli()
	metadata, _ := json.Marshal(metadataValue)
	lookup, lookupArgs, err := query.NewSelectBuilder(s.dialect, "_integration_invocations").Columns("status").Where(query.Equal("invocation_id", id)).Build()
	if err != nil {
		return err
	}
	var current string
	err = s.database.QueryRowContext(ctx, lookup, lookupArgs...).Scan(&current)
	if err == nil {
		where := query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, request.TenantID, "_integration_invocations", id), query.Equal("invocation_id", id), query.Equal("tenant_id", request.TenantID), query.Equal("connection_key", connection.Key), query.Equal("connector_key", connection.ConnectorKey), query.Equal("operation", request.Operation))
		if s.capture.Offline() {
			// Under the exclusive offline gate a running row can only be a
			// previously interrupted local transaction. No external effect occurred.
			where = query.And(where, query.In("status", "failed", "running"))
		} else if s.capture.Reserved(connection.Key) {
			where = query.And(where, query.Equal("status", "failed"))
		}
		update, args, buildErr := query.NewUpdateBuilder(s.dialect, "_integration_invocations").Set("status", "running").Set("error", nil).Set("metadata_json", string(metadata)).Set("updated_at", now).Where(where).Build()
		if buildErr != nil {
			return buildErr
		}
		result, execErr := s.database.ExecContext(ctx, update, args...)
		if execErr != nil {
			return execErr
		}
		count, execErr := result.RowsAffected()
		if execErr != nil {
			return execErr
		}
		if count != 1 {
			return fmt.Errorf("Integration invocation claim changed")
		}
		return nil
	}
	if err != sql.ErrNoRows {
		return err
	}
	return s.insertInvocation(ctx, id, request, connection, metadata)
}

// insertInvocation claims one identity with a unique primary-key insert. The
// synchronous sensitive-call path must not use the delivery retry transition.
func (s *DeliveryStore) insertInvocation(ctx context.Context, id string, request integrationmodel.DeliveryRequest, connection deliveryConnection, metadata []byte) error {
	if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, request.TenantID, subjectFenceReference{"connection", "", connection.Key}, subjectFenceReference{"message", "", request.MessageID}, subjectFenceReference{"row", "_integration_invocations", id}); err != nil {
		return err
	}
	now := time.Now().UTC().UnixMilli()
	requestRef := request.MessageID
	if s.capture.Reserved(connection.Key) {
		requestRef = id
	}
	queryValue, args, err := query.NewInsertBuilder(s.dialect, "_integration_invocations").Columns("invocation_id", "tenant_id", "connector_key", "provider_key", "connection_key", "operation", "status", "duration_ms", "request_ref", "response_ref", "error", "event_id", "object_key", "record_id", "workflow_execution_id", "metadata_json", "created_at", "updated_at").Values(id, request.TenantID, request.ConnectorKey, connection.ProviderKey, connection.Key, request.Operation, "running", int64(0), requestRef, nil, nil, nil, nil, nil, nil, string(metadata), now, now).Build()
	if err != nil {
		return err
	}
	result, err := s.database.ExecContext(ctx, queryValue, args...)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("Integration invocation claim changed")
	}
	return nil
}

func (s *DeliveryStore) finishInvocation(ctx context.Context, tenantID, id, status, responseRef, errorText string) error {
	return s.finishInvocationWithProviderError(ctx, tenantID, id, status, responseRef, errorText, nil, nil)
}

func (s *DeliveryStore) finishInvocationWithProviderError(ctx context.Context, tenantID, id, status, responseRef, errorText string, callErr error, scope *capture.Scope) error {
	completedAt := time.Now().UTC()
	update := query.NewUpdateBuilder(s.dialect, "_integration_invocations").Set("status", string(status)).Set("response_ref", responseRef).Set("error", errorText).Set("updated_at", completedAt.UnixMilli())
	if scope != nil {
		meta, _ := json.Marshal(scope.Metadata())
		update = update.Set("metadata_json", string(meta)).Set("capture_expires_at", scope.ExpiresAt().UnixMilli())
	}
	queryValue, args, err := update.Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, tenantID, "_integration_invocations", id), query.Equal("invocation_id", id))).Build()
	if err != nil {
		return err
	}
	tx, err := s.database.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, queryValue, args...)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("Integration invocation completion changed")
	}
	if scope != nil {
		if callErr == nil {
			if err := s.commitScenario(ctx, tx, scope); err != nil {
				return err
			}
		}
		if err := ExpireCaptureSummaries(ctx, tx, s.dialect, s.capture, completedAt); err != nil {
			return err
		}
	}
	if code, ok := connector.ProviderErrorCodeOf(callErr); ok {
		if code == "google.http_429" {
			if err := recordGoogleHTTP429Foreground(ctx, tx, s.dialect, id, completedAt); err != nil {
				return fmt.Errorf("record Integration foreground Google HTTP 429 event: %w", err)
			}
		}
		if isGoogleGmailRateLimitCode(code) {
			if err := recordGoogleGmailRateLimit(ctx, tx, s.dialect, code, id, true, completedAt); err != nil {
				return fmt.Errorf("record Integration foreground Google Gmail rate-limit event: %w", err)
			}
		}
		if isFeishuRateLimitCode(code) {
			if err := recordFeishuRateLimit(ctx, tx, s.dialect, id, true, completedAt); err != nil {
				return fmt.Errorf("record Integration foreground Feishu rate-limit event: %w", err)
			}
		}
	}
	return tx.Commit()
}

func (s *DeliveryStore) receipt(ctx context.Context, messageID, id string, expected *integrationmodel.DeliveryRequest) (integrationmodel.DeliveryReceipt, bool, error) {
	queryValue, args, err := query.NewSelectBuilder(s.dialect, "_integration_invocations").Columns("status", "response_ref", "error", "tenant_id", "connection_key", "connector_key", "operation").Where(query.Equal("invocation_id", id)).Build()
	if err != nil {
		return integrationmodel.DeliveryReceipt{}, false, err
	}
	var status string
	var responseRef, errorText sql.NullString
	var tenant, key, kind, operation string
	if err := s.database.QueryRowContext(ctx, queryValue, args...).Scan(&status, &responseRef, &errorText, &tenant, &key, &kind, &operation); err == sql.ErrNoRows {
		return integrationmodel.DeliveryReceipt{}, false, nil
	} else if err != nil {
		return integrationmodel.DeliveryReceipt{}, false, err
	}
	if expected == nil && s.capture.Reserved(key) {
		// The bare message-ID lookup does not carry a tenant on the wire.
		scope, ok := integrationmodel.AccessScopeFromContext(ctx)
		if !ok || scope.TenantID != tenant || !scope.Unrestricted {
			return integrationmodel.DeliveryReceipt{}, false, capture.ErrDenied
		}
	}
	if expected != nil {
		r := expected
		if tenant != r.TenantID || (r.ConnectionKey != "" && key != r.ConnectionKey) || kind != r.ConnectorKey || operation != r.Operation {
			return integrationmodel.DeliveryReceipt{}, false, fmt.Errorf("delivery identity conflict")
		}
	}
	receipt := integrationmodel.DeliveryReceipt{MessageID: messageID, InvocationID: id, Status: status, ResultRef: responseRef.String}
	if errorText.String != "" {
		receipt.ErrorCode = "provider_call_failed"
	}
	return receipt, true, nil
}

func deliveryInvocationID(messageID string) (string, error) {
	return entityid.Derive("intinv", "integration.delivery", messageID)
}
func providerOperation(descriptor connector.ProviderDescriptor, key string) (connector.OperationDescriptor, bool) {
	for _, operation := range descriptor.Operations {
		if operation.Key == key {
			return operation, true
		}
	}
	return connector.OperationDescriptor{}, false
}
