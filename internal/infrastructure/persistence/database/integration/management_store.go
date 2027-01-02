package integration

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectorprobe"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	"github.com/domainry/domainry-orm/query"
	"github.com/domainry/domainry-orm/sqlhost"
	modernsqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// ManagementStore is the only owner-side DML implementation for Integration
// configuration. Runtime projections consume it through the SDK and never read
// these tables directly.
type ManagementStore struct {
	database         sqlhost.DBTX
	transactions     modulehost.Database
	dialect          modulehost.Dialect
	cipher           modulehost.SecretMaterialCipher
	delivery         *DeliveryStore
	subjectLifecycle *SubjectLifecyclePersistence
	providerQuota    ProviderQuotaObserver
	providerStreams  providerStreamChangeNotifier
}

type providerStreamChangeNotifier interface {
	NotifyProviderStreamChange(tenantID, connectionKey string)
}

// ProviderQuotaObserver supplies installation-owned official provider quota
// evidence. It must not use a user's Connection credentials.
type ProviderQuotaObserver interface {
	ObserveProviderQuota(context.Context, time.Time) (integrationsdk.ProviderQuotaSnapshot, error)
}

func NewManagementStore(database modulehost.Database, dialect modulehost.Dialect, cipher modulehost.SecretMaterialCipher, delivery *DeliveryStore, subjectLifecycle ...*SubjectLifecyclePersistence) *ManagementStore {
	return &ManagementStore{database: database, transactions: database, dialect: dialect, cipher: cipher, delivery: delivery, subjectLifecycle: subjectLifecyclePersistence(subjectLifecycle)}
}

func (s *ManagementStore) ConfigureProviderQuotaObserver(observer ProviderQuotaObserver) {
	s.providerQuota = observer
}

func (s *ManagementStore) ConfigureProviderStreamChangeNotifier(notifier providerStreamChangeNotifier) {
	s.providerStreams = notifier
}

func (s *ManagementStore) notifyProviderStreamChanges(tenantID string, connectionKeys ...string) {
	if s.providerStreams == nil {
		return
	}
	for _, connectionKey := range connectionKeys {
		s.providerStreams.NotifyProviderStreamChange(strings.TrimSpace(tenantID), strings.TrimSpace(connectionKey))
	}
}

func (s *ManagementStore) withTransaction(ctx context.Context, operation func(*ManagementStore) error) error {
	if s.transactions == nil {
		return operation(s)
	}
	tx, err := s.transactions.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	scoped := *s
	scoped.database, scoped.transactions = tx, nil
	if err := operation(&scoped); err != nil {
		return err
	}
	return tx.Commit()
}

// A WAL reader cannot upgrade a stale snapshot to a writer. Retry only the
// database work of a connection change after rollback. A commit error, a
// notification or an operation inside a host transaction must never be replayed.
func (s *ManagementStore) withConnectionWrite(ctx context.Context, operation func(*ManagementStore) error) error {
	if s.transactions == nil {
		return operation(s)
	}
	const maxAttempts = 3
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var stale bool
		err := s.withTransaction(ctx, func(tx *ManagementStore) error {
			err := operation(tx)
			var driverErr *modernsqlite.Error
			stale = errors.As(err, &driverErr) && driverErr.Code() == sqlite3.SQLITE_BUSY_SNAPSHOT
			return err
		})
		if !stale || attempt == maxAttempts {
			return err
		}
	}
}

func (s *ManagementStore) requireScopedCandidate(ctx context.Context, table, keyColumn, tenantID, key string) error {
	where, err := scopedWhere(ctx, strings.TrimSpace(tenantID), "", "", query.Equal(keyColumn, strings.TrimSpace(key)))
	if err != nil {
		return err
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, table).Columns("id").Where(where).Limit(1).Build()
	if err != nil {
		return err
	}
	var id int64
	if err := s.database.QueryRowContext(ctx, statement, args...).Scan(&id); err == sql.ErrNoRows {
		return fmt.Errorf("Integration resource was not found")
	} else if err != nil {
		return err
	}
	return nil
}

func ownerNow() string { return time.Now().UTC().Truncate(time.Millisecond).Format(time.RFC3339Nano) }

func ownerRevisionAfter(previous string) string {
	now := time.Now().UTC().UnixMilli()
	if previousMillis := timestampMillis(previous); now <= previousMillis {
		now = previousMillis + 1
	}
	return timestampString(now)
}

func ownerID(prefix, tenantID, key string) string {
	digest := sha256.Sum256([]byte(strings.TrimSpace(tenantID) + "\x00" + strings.TrimSpace(key)))
	return prefix + hex.EncodeToString(digest[:16])
}

func ownerJSON(value any, fallback string) (string, error) {
	if value == nil {
		return fallback, nil
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return string(payload), nil
}

func requiredOwnerValue(label, value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("Integration %s is required", label)
	}
	return value, nil
}

func (s *ManagementStore) ListConnections(ctx context.Context, tenantID string) ([]integrationsdk.Connection, error) {
	tenantID, err := requiredOwnerValue("tenant ID", tenantID)
	if err != nil {
		return nil, err
	}
	where, err := scopedWhere(ctx, tenantID, "", "")
	if err != nil {
		return nil, err
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_connections").
		Columns("connection_key", "tenant_id", "connector_key", "provider_key", "name", "status", "config_json", "secret_refs_json", "created_by", "created_at", "updated_at").
		Where(where).OrderBy(query.Ascending("connection_key")).Build()
	if err != nil {
		return nil, err
	}
	rows, err := s.database.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, fmt.Errorf("list Integration connections: %w", err)
	}
	defer rows.Close()
	values := []integrationsdk.Connection{}
	for rows.Next() {
		value, err := scanConnection(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

type rowScanner interface{ Scan(...any) error }

func scanConnection(row rowScanner) (integrationsdk.Connection, error) {
	var value integrationsdk.Connection
	var name, createdBy sql.NullString
	var configJSON, refsJSON string
	var createdAt, updatedAt int64
	if err := row.Scan(&value.Key, &value.TenantID, &value.ConnectorKey, &value.ProviderKey, &name, &value.Status, &configJSON, &refsJSON, &createdBy, &createdAt, &updatedAt); err != nil {
		return value, err
	}
	value.Name, value.CreatedBy, value.CreatedAt, value.UpdatedAt = name.String, createdBy.String, timestampString(createdAt), timestampString(updatedAt)
	if err := json.Unmarshal([]byte(configJSON), &value.Config); err != nil {
		return value, fmt.Errorf("decode Integration connection config: %w", err)
	}
	if err := json.Unmarshal([]byte(refsJSON), &value.SecretRefs); err != nil {
		return value, fmt.Errorf("decode Integration connection secret references: %w", err)
	}
	return value, nil
}

func (s *ManagementStore) GetConnection(ctx context.Context, tenantID, key string) (integrationsdk.Connection, error) {
	tenantID, err := requiredOwnerValue("tenant ID", tenantID)
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	key, err = requiredOwnerValue("connection key", key)
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	where, err := scopedWhere(ctx, tenantID, "", "", query.Equal("connection_key", key))
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	statement, args, err := query.NewSelectBuilder(s.dialect, "_integration_connections").
		Columns("connection_key", "tenant_id", "connector_key", "provider_key", "name", "status", "config_json", "secret_refs_json", "created_by", "created_at", "updated_at").
		Where(where).Limit(1).Build()
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	value, err := scanConnection(s.database.QueryRowContext(ctx, statement, args...))
	if err == sql.ErrNoRows {
		return value, fmt.Errorf("Integration connection %q was not found", key)
	}
	return value, err
}

func (s *ManagementStore) UpsertConnection(ctx context.Context, tenantID, key, actorID string, input integrationsdk.ConnectionInput) (integrationsdk.Connection, error) {
	if s.delivery != nil && s.delivery.capture.Reserved(strings.TrimSpace(key)) {
		return integrationsdk.Connection{}, capture.ErrDenied
	}
	if err := requireAllDataScope(ctx, strings.TrimSpace(tenantID)); err != nil {
		return integrationsdk.Connection{}, err
	}
	if s.transactions != nil {
		var value integrationsdk.Connection
		err := s.withConnectionWrite(ctx, func(store *ManagementStore) error {
			var operationErr error
			value, operationErr = store.UpsertConnection(ctx, tenantID, key, actorID, input)
			return operationErr
		})
		if err == nil {
			s.notifyProviderStreamChanges(tenantID, key)
		}
		return value, err
	}
	if err := guardSubjectWrite(ctx, s.database, s.dialect, s.subjectLifecycle, tenantID, subjectFenceReference{"connection", "", key}, subjectFenceReference{"subject", "", actorID}); err != nil {
		return integrationsdk.Connection{}, err
	}
	tenantID, err := requiredOwnerValue("tenant ID", tenantID)
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	key, err = requiredOwnerValue("connection key", key)
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	input.ConnectorKey, err = requiredOwnerValue("connector key", input.ConnectorKey)
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	input.ProviderKey, err = requiredOwnerValue("provider key", input.ProviderKey)
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	if strings.TrimSpace(input.Status) == "" {
		input.Status = "configured"
	}
	if !validConnectionStatus(input.Status) {
		return integrationsdk.Connection{}, fmt.Errorf("Integration connection %q has invalid status %q", key, input.Status)
	}
	if s.delivery == nil || s.delivery.providers == nil {
		return integrationsdk.Connection{}, fmt.Errorf("Integration Provider registry is unavailable")
	}
	provider, found := s.delivery.providers.Provider(input.ConnectorKey, input.ProviderKey)
	if !found {
		return integrationsdk.Connection{}, fmt.Errorf("Integration provider %s/%s is unavailable", input.ConnectorKey, input.ProviderKey)
	}
	normalized, err := normalizeProviderConnection(provider, connector.Connection{
		Key: key, TenantID: tenantID, ConnectorKey: input.ConnectorKey, ProviderKey: input.ProviderKey,
		Name: input.Name, Status: input.Status, Config: input.Config, SecretRefs: input.SecretRefs,
	}, input.Status == "active" || input.Status == "inactive")
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	if err := capture.RejectReservedDestination(input.ConnectorKey, normalized.Config); err != nil {
		return integrationsdk.Connection{}, err
	}
	input.Config, input.SecretRefs = normalized.Config, normalized.SecretRefs
	configJSON, err := ownerJSON(input.Config, `{}`)
	if err != nil {
		return integrationsdk.Connection{}, fmt.Errorf("encode Integration connection config: %w", err)
	}
	refsJSON, err := ownerJSON(input.SecretRefs, `{}`)
	if err != nil {
		return integrationsdk.Connection{}, fmt.Errorf("encode Integration connection secret references: %w", err)
	}
	now := ownerNow()
	where, err := scopedWhere(ctx, tenantID, "", "", query.Equal("connection_key", key))
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	lookup, lookupArgs, err := query.NewSelectBuilder(s.dialect, "_integration_connections").Columns("connection_key", "updated_at").Where(where).Limit(1).Build()
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	var existingKey string
	var previous int64
	lookupErr := s.database.QueryRowContext(ctx, lookup, lookupArgs...).Scan(&existingKey, &previous)
	if lookupErr == nil {
		now = timestampString(max(previous+1, timestampMillis(now)))
	}
	if lookupErr != nil && lookupErr != sql.ErrNoRows {
		return integrationsdk.Connection{}, lookupErr
	}
	if lookupErr == sql.ErrNoRows {
		actorID, _ = scopeOwner(ctx, actorID)
		revision, err := newCredentialRevision()
		if err != nil {
			return integrationsdk.Connection{}, err
		}
		statement, args, buildErr := query.NewInsertBuilder(s.dialect, "_integration_connections").Columns(
			"connection_key", "tenant_id", "connector_key", "provider_key", "name", "status", "config_json", "secret_refs_json", "credential_revision", "created_by", "created_at", "updated_at",
		).Values(key, tenantID, input.ConnectorKey, input.ProviderKey, input.Name, input.Status, configJSON, refsJSON, revision, actorID, timestampMillis(now), timestampMillis(now)).Build()
		if buildErr != nil {
			return integrationsdk.Connection{}, buildErr
		}
		if _, err := s.database.ExecContext(ctx, statement, args...); err != nil {
			return integrationsdk.Connection{}, fmt.Errorf("insert Integration connection: %w", err)
		}
	} else {
		statement, args, buildErr := query.NewUpdateBuilder(s.dialect, "_integration_connections").
			Set("connector_key", input.ConnectorKey).Set("provider_key", input.ProviderKey).Set("name", input.Name).
			Set("status", input.Status).Set("config_json", configJSON).Set("secret_refs_json", refsJSON).Set("updated_at", timestampMillis(now)).
			Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, tenantID, "_integration_connections", ownerID("connection_", tenantID, key)), where)).Build()
		if buildErr != nil {
			return integrationsdk.Connection{}, buildErr
		}
		if _, err := s.database.ExecContext(ctx, statement, args...); err != nil {
			return integrationsdk.Connection{}, fmt.Errorf("update Integration connection: %w", err)
		}
	}
	connection := integrationsdk.Connection{Key: key, TenantID: tenantID, ConnectorKey: input.ConnectorKey, ProviderKey: input.ProviderKey, Name: input.Name, Status: input.Status, Config: input.Config, SecretRefs: input.SecretRefs}
	if err = s.syncConnectionAccountSecrets(ctx, connection); err != nil {
		return integrationsdk.Connection{}, err
	}
	if err = materializeProviderTasks(ctx, s.database, s.dialect, s.delivery.providers, s.subjectLifecycle, connector.Connection{
		Key: connection.Key, TenantID: connection.TenantID, ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey,
		Name: connection.Name, Status: connection.Status, Config: connection.Config, SecretRefs: connection.SecretRefs,
	}, time.UnixMilli(timestampMillis(now))); err != nil {
		return integrationsdk.Connection{}, err
	}
	if err = s.syncProviderAccountRouteStatus(ctx, connection); err != nil {
		return integrationsdk.Connection{}, err
	}
	return s.GetConnection(ctx, tenantID, key)
}

func (s *ManagementStore) DeleteConnection(ctx context.Context, tenantID, key string) error {
	if s.delivery != nil && s.delivery.capture.Reserved(strings.TrimSpace(key)) {
		return capture.ErrDenied
	}
	if err := requireAllDataScope(ctx, strings.TrimSpace(tenantID)); err != nil {
		return err
	}
	if s.transactions != nil {
		err := s.withConnectionWrite(ctx, func(store *ManagementStore) error { return store.DeleteConnection(ctx, tenantID, key) })
		if err == nil {
			s.notifyProviderStreamChanges(tenantID, key)
		}
		return err
	}
	if err := s.requireScopedCandidate(ctx, "_integration_connections", "connection_key", tenantID, key); err != nil {
		return err
	}
	if err := cancelProviderTasksForConnection(ctx, s.database, s.dialect, s.subjectLifecycle, strings.TrimSpace(tenantID), strings.TrimSpace(key), time.Now().UTC()); err != nil {
		return err
	}
	if err := s.deleteProviderAccountRoutes(ctx, tenantID, key); err != nil {
		return err
	}
	if err := deleteProviderWakeReceipts(ctx, s.database, s.dialect, strings.TrimSpace(tenantID), strings.TrimSpace(key)); err != nil {
		return err
	}
	where, err := scopedWhere(ctx, strings.TrimSpace(tenantID), "", "", query.Equal("connection_key", strings.TrimSpace(key)))
	if err != nil {
		return err
	}
	accountWhere := query.And(query.Equal("tenant_id", strings.TrimSpace(tenantID)), query.Equal("connection_key", strings.TrimSpace(key)))
	release, releaseArgs, buildErr := query.NewUpdateBuilder(s.dialect, "_integration_secrets").Set("connection_key", "").Where(accountWhere).Build()
	if buildErr != nil {
		return buildErr
	}
	if _, execErr := s.database.ExecContext(ctx, release, releaseArgs...); execErr != nil {
		return execErr
	}
	deleteAccount, deleteAccountArgs, buildErr := query.NewDeleteBuilder(s.dialect, "_integration_connection_accounts").Where(accountWhere).Build()
	if buildErr != nil {
		return buildErr
	}
	if _, execErr := s.database.ExecContext(ctx, deleteAccount, deleteAccountArgs...); execErr != nil {
		return execErr
	}
	statement, args, err := query.NewDeleteBuilder(s.dialect, "_integration_connections").Where(where).Build()
	if err != nil {
		return err
	}
	result, err := s.database.ExecContext(ctx, statement, args...)
	if err != nil {
		return fmt.Errorf("delete Integration connection: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return fmt.Errorf("Integration connection %q was not found", key)
	}
	return nil
}

func (s *ManagementStore) SetConnectionStatus(ctx context.Context, tenantID, key, status, _ string) (integrationsdk.Connection, error) {
	if s.delivery != nil && s.delivery.capture.Reserved(strings.TrimSpace(key)) {
		return integrationsdk.Connection{}, capture.ErrDenied
	}
	if err := requireAllDataScope(ctx, strings.TrimSpace(tenantID)); err != nil {
		return integrationsdk.Connection{}, err
	}
	if s.transactions != nil {
		var value integrationsdk.Connection
		err := s.withConnectionWrite(ctx, func(store *ManagementStore) error {
			var operationErr error
			value, operationErr = store.SetConnectionStatus(ctx, tenantID, key, status, "")
			return operationErr
		})
		if err == nil {
			s.notifyProviderStreamChanges(tenantID, key)
		}
		return value, err
	}
	status, err := requiredOwnerValue("connection status", status)
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	if !validConnectionStatus(status) {
		return integrationsdk.Connection{}, fmt.Errorf("Integration connection %q has invalid status %q", key, status)
	}
	if status == "active" || status == "inactive" {
		connection, readErr := s.GetConnection(ctx, tenantID, key)
		if readErr != nil {
			return integrationsdk.Connection{}, readErr
		}
		provider, found := s.delivery.providers.Provider(connection.ConnectorKey, connection.ProviderKey)
		if !found {
			return integrationsdk.Connection{}, fmt.Errorf("Integration provider %s/%s is unavailable", connection.ConnectorKey, connection.ProviderKey)
		}
		if status == "active" {
			if err := capture.RejectReservedDestination(connection.ConnectorKey, connection.Config); err != nil {
				return integrationsdk.Connection{}, err
			}
		}
		if _, validateErr := normalizeProviderConnection(provider, connector.Connection{
			Key: connection.Key, TenantID: connection.TenantID, ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey,
			Name: connection.Name, Status: status, Config: connection.Config, SecretRefs: connection.SecretRefs,
		}, true); validateErr != nil {
			return integrationsdk.Connection{}, validateErr
		}
	}
	where, err := scopedWhere(ctx, strings.TrimSpace(tenantID), "", "", query.Equal("connection_key", strings.TrimSpace(key)))
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	statement, args, err := query.NewUpdateBuilder(s.dialect, "_integration_connections").Set("status", status).Set("updated_at", now.UnixMilli()).Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, strings.TrimSpace(tenantID), "_integration_connections", ownerID("connection_", tenantID, key)), where)).Build()
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	result, err := s.database.ExecContext(ctx, statement, args...)
	if err != nil {
		return integrationsdk.Connection{}, fmt.Errorf("update Integration connection status: %w", err)
	}
	if affected, _ := result.RowsAffected(); affected == 0 {
		return integrationsdk.Connection{}, fmt.Errorf("Integration connection %q was not found", key)
	}
	connection, err := s.GetConnection(ctx, tenantID, key)
	if err != nil {
		return integrationsdk.Connection{}, err
	}
	if err = materializeProviderTasks(ctx, s.database, s.dialect, s.delivery.providers, s.subjectLifecycle, connector.Connection{
		Key: connection.Key, TenantID: connection.TenantID, ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey,
		Name: connection.Name, Status: connection.Status, Config: connection.Config, SecretRefs: connection.SecretRefs,
	}, now); err != nil {
		return integrationsdk.Connection{}, err
	}
	if err = s.syncProviderAccountRouteStatus(ctx, connection); err != nil {
		return integrationsdk.Connection{}, err
	}
	return connection, nil
}

func (s *ManagementStore) TestConnection(ctx context.Context, tenantID, key string, request integrationsdk.ConnectionTestRequest) (integrationsdk.ConnectionTestResult, error) {
	if request.Operation != "" && request.Operation != connectionTestOperation {
		return integrationsdk.ConnectionTestResult{}, fmt.Errorf("connection probe only supports test_connection")
	}
	connection, err := s.GetConnection(ctx, tenantID, key)
	if err != nil {
		return integrationsdk.ConnectionTestResult{}, err
	}
	if connection.Status == "inactive" || connection.Status == "revoked" {
		return integrationsdk.ConnectionTestResult{}, fmt.Errorf("cannot test an inactive or revoked connection")
	}
	if connection.ConnectorKey == "webhook" && !request.Confirm && (s.delivery == nil || !s.delivery.capture.Reserved(key)) {
		return integrationsdk.ConnectionTestResult{}, fmt.Errorf("webhook probe requires confirmation")
	}
	expectation, err := connectorprobe.Plan(connection.ConnectorKey, connection.ProviderKey, connection.Config, request.Input, request.Payload)
	if err != nil {
		return integrationsdk.ConnectionTestResult{}, err
	}
	receiptID, err := randomOwnerToken("connection_test_")
	if err != nil {
		return integrationsdk.ConnectionTestResult{}, err
	}
	started := time.Now().UTC()
	revision, err := s.probeRevision(ctx, connection)
	if err != nil {
		return integrationsdk.ConnectionTestResult{}, err
	}
	scope, _ := integrationmodel.AccessScopeFromContext(ctx)
	attempt := connectionTestAttempt{
		connection: connection, id: receiptID, started: started, revision: revision, expectation: expectation,
		personal: scope.PermissionKey == integrationsdk.ActionIntegrationConnectionAccountsTest,
	}
	// Personal account probes are not part of tenant management history.
	if !attempt.personal {
		if err := s.beginConnectionTest(ctx, attempt); err != nil {
			return integrationsdk.ConnectionTestResult{}, err
		}
	}
	result, probeErr := s.runConnectionTest(ctx, attempt)
	if attempt.personal {
		if result.Receipt.ErrorCode == "probe_unsupported" || result.Receipt.ErrorCode == "provider_unavailable" {
			return integrationsdk.ConnectionTestResult{}, fmt.Errorf("account connection test unavailable")
		}
		return result, probeErr
	}
	if result.Receipt.Status == "" {
		result.Receipt = integrationsdk.DeliveryReceipt{MessageID: receiptID, Status: integrationsdk.DeliveryStatusFailed}
	}
	if err := s.finishConnectionTest(ctx, attempt, result, probeErr); err != nil {
		return result, errors.Join(probeErr, err)
	}
	// Only a persisted, classified provider outcome may cross the HTTP
	// boundary as a failed receipt. Policy and storage errors remain errors.
	if _, ok := connector.ProviderErrorCodeOf(probeErr); ok && result.Receipt.Status == integrationsdk.DeliveryStatusFailed && result.Operation == connectionTestOperation {
		result.Receipt.ErrorCode = "probe_failed"
	}
	return result, probeErr
}

func (s *ManagementStore) runConnectionTest(ctx context.Context, attempt connectionTestAttempt) (integrationsdk.ConnectionTestResult, error) {
	connection, receiptID := attempt.connection, attempt.id
	tenantID := connection.TenantID
	if s.delivery == nil {
		return integrationsdk.ConnectionTestResult{}, fmt.Errorf("Integration delivery is unavailable")
	}
	enabled, err := s.delivery.capture.Check(tenantID, connection.Key, connection.ConnectorKey, connection.ProviderKey)
	if err != nil {
		return integrationsdk.ConnectionTestResult{}, err
	}
	var observation *capture.Scope
	if enabled {
		if err := s.delivery.capture.ValidateTarget(connection.ConnectorKey, connection.Config, len(connection.SecretRefs)); err != nil {
			return integrationsdk.ConnectionTestResult{}, err
		}
		ctx, observation, err = s.delivery.capture.Begin(ctx, tenantID, connection.Key, connection.ConnectorKey, connection.ProviderKey, connectionTestOperation, receiptID)
		if err != nil {
			return integrationsdk.ConnectionTestResult{}, err
		}
	} else if err := capture.RejectReservedDestination(connection.ConnectorKey, connection.Config); err != nil {
		return integrationsdk.ConnectionTestResult{}, err
	}
	provider, found := s.delivery.providers.Provider(connection.ConnectorKey, connection.ProviderKey)
	if !found {
		return unavailableProbe(connection, receiptID, "provider_unavailable"), nil
	}
	tester, ok := provider.(connector.ConnectionTester)
	if !ok {
		return unavailableProbe(connection, receiptID, "probe_unsupported"), nil
	}
	providerConnection, err := normalizeProviderConnection(provider, connector.Connection{
		Key: connection.Key, TenantID: connection.TenantID, ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey,
		Name: connection.Name, Status: connection.Status, Config: connection.Config, SecretRefs: connection.SecretRefs,
	}, true)
	if err != nil {
		return integrationsdk.ConnectionTestResult{}, err
	}
	resolvedSecrets, err := s.delivery.resolveProviderSecrets(ctx, tenantID, connection.SecretRefs)
	if err != nil {
		return integrationsdk.ConnectionTestResult{Connection: connection, Operation: connectionTestOperation}, err
	}
	result, err := tester.TestConnection(ctx, connector.TestConnectionRequest{
		ConnectorKey: connection.ConnectorKey, ProviderKey: connection.ProviderKey, Connection: providerConnection,
		Secrets: resolvedSecrets.Values, Principal: connector.Principal{TenantID: tenantID, IsAuthenticated: true},
	})
	facts := integrationmodel.ReadProbeFacts(result.Details)
	if facts.Failed() {
		result.Connected = false
	}
	err = observation.Verify(err)
	err = s.delivery.persistProviderSecretUpdates(ctx, tenantID, connection.SecretRefs, resolvedSecrets.Versions, result.SecretUpdates, err)
	receipt := integrationsdk.DeliveryReceipt{MessageID: receiptID, Status: integrationsdk.DeliveryStatusSucceeded}
	if err == nil && result.Connected {
		current, readErr := s.probeRevision(ctx, connection)
		switch {
		case readErr != nil:
			err = readErr
		case current != attempt.revision:
			err = fmt.Errorf("connection changed during probe")
		case !enabled && !attempt.personal:
			receipt.ResultRef, receipt.ErrorCode = attempt.expectation.Compare(result.Details, facts)
			if receipt.ErrorCode == "" && facts.VerifiedByTester() {
				err = s.replaceTestAccountRoutes(ctx, connection, result.Details, receiptID)
			}
		case !enabled && facts.VerifiedByTester():
			err = s.replaceProviderAccountRoutes(ctx, connection, result.Details)
		}
	}
	if err != nil || !result.Connected || receipt.ErrorCode != "" {
		receipt.Status = integrationsdk.DeliveryStatusFailed
		receipt.ResultRef = ""
	}
	if enabled {
		receipt.ResultRef = observation.Reference(err)
		result.Details = json.RawMessage(`{"capture":true,"external_verified":false}`)
	}
	value := integrationsdk.ConnectionTestResult{Connection: connection, Operation: connectionTestOperation, Response: append(json.RawMessage(nil), result.Details...), Receipt: receipt}
	completedAt := time.Now().UTC()
	if code, ok := connector.ProviderErrorCodeOf(err); ok {
		if code == "google.http_429" {
			if metricErr := recordGoogleHTTP429Foreground(ctx, s.database, s.dialect, receipt.MessageID, completedAt); metricErr != nil {
				return value, fmt.Errorf("record Integration connection-test Google HTTP 429 event: %w", metricErr)
			}
		}
		if isGoogleGmailRateLimitCode(code) {
			if metricErr := recordGoogleGmailRateLimit(ctx, s.database, s.dialect, code, receipt.MessageID, true, completedAt); metricErr != nil {
				return value, fmt.Errorf("record Integration connection-test Google Gmail rate-limit event: %w", metricErr)
			}
		}
		if isFeishuRateLimitCode(code) {
			if metricErr := recordFeishuRateLimit(ctx, s.database, s.dialect, receipt.MessageID, true, completedAt); metricErr != nil {
				return value, fmt.Errorf("record Integration connection-test Feishu rate-limit event: %w", metricErr)
			}
		}
	}
	return value, err
}

func randomOwnerToken(prefix string) (string, error) {
	buffer := make([]byte, 32)
	if _, err := rand.Read(buffer); err != nil {
		return "", err
	}
	return prefix + base64.RawURLEncoding.EncodeToString(buffer), nil
}
