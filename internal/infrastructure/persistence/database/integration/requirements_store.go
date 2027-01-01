package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	metadatasdk "github.com/domainry/domainry-metadata-sdk"
	"github.com/domainry/domainry-orm/query"
)

type RequirementsStore struct {
	capture          *capture.Policy
	database         modulehost.Database
	dialect          modulehost.Dialect
	providers        modulehost.ProviderRegistry
	definitions      metadatasdk.DefinitionStore
	subjectLifecycle *SubjectLifecyclePersistence
}

func NewRequirementsStore(database modulehost.Database, dialect modulehost.Dialect, providers modulehost.ProviderRegistry, definitions metadatasdk.DefinitionStore, subjectLifecycle ...*SubjectLifecyclePersistence) *RequirementsStore {
	return &RequirementsStore{database: database, dialect: dialect, providers: providers, definitions: definitions, subjectLifecycle: subjectLifecyclePersistence(subjectLifecycle)}
}

func (s *RequirementsStore) SynchronizeConnections(ctx context.Context, requirements []integrationmodel.ConnectionRequirement) error {
	for _, requirement := range requirements {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.capture.Offline() {
			if s.capture.TenantID() != requirement.TenantID {
				return capture.ErrDenied
			}
			if !s.capture.Reserved(requirement.Key) {
				continue
			}
			// Never merge production endpoints, resource settings or credentials.
			requirement.Config = json.RawMessage(`{}`)
		}
		provider, found := s.providers.Provider(strings.TrimSpace(requirement.ConnectorKey), strings.TrimSpace(requirement.ProviderKey))
		if !found {
			return fmt.Errorf("Integration provider %s/%s required by connection %q is unavailable", requirement.ConnectorKey, requirement.ProviderKey, requirement.Key)
		}
		var config map[string]any
		if err := json.Unmarshal(requirement.Config, &config); err != nil {
			return fmt.Errorf("decode Integration connection %q config: %w", requirement.Key, err)
		}
		enabled, err := s.capture.Check(requirement.TenantID, requirement.Key, requirement.ConnectorKey, requirement.ProviderKey)
		if err != nil {
			return err
		}
		if enabled {
			if config == nil {
				config = map[string]any{}
			}
			for k, v := range s.capture.Defaults(requirement.ConnectorKey) {
				if _, ok := config[k]; !ok {
					config[k] = v
				}
			}
			if err := s.capture.ValidateTarget(requirement.ConnectorKey, config, 0); err != nil {
				return err
			}
			if requirement.Status == "" || requirement.Status == "configured" {
				requirement.Status = "active"
			}
		} else if err := capture.RejectReservedDestination(requirement.ConnectorKey, config); err != nil {
			return err
		}
		withDefaults, err := connector.ApplyConfigDefaults(provider.Descriptor().ConfigFields, config)
		if err != nil {
			return fmt.Errorf("apply Integration connection %q defaults: %w", requirement.Key, err)
		}
		config = withDefaults
		if err := s.synchronizeConnection(ctx, requirement, provider, found, config); err != nil {
			return err
		}
	}
	return nil
}

func (s *RequirementsStore) synchronizeConnection(ctx context.Context, requirement integrationmodel.ConnectionRequirement, provider connector.Adapter, providerAvailable bool, config map[string]any) error {
	queryValue, args, err := query.NewSelectBuilder(s.dialect, "_integration_connections").
		Columns("name", "status", "config_json", "secret_refs_json", "created_by", "connector_key", "provider_key", "updated_at").
		Where(query.And(query.Equal("tenant_id", requirement.TenantID), query.Equal("connection_key", requirement.Key))).Limit(1).Build()
	if err != nil {
		return fmt.Errorf("build Integration connection requirement lookup: %w", err)
	}
	var name, status, configJSON, secretRefsJSON, createdBy, existingConnector, existingProvider string
	var previous int64
	lookupErr := s.database.QueryRowContext(ctx, queryValue, args...).Scan(&name, &status, &configJSON, &secretRefsJSON, &createdBy, &existingConnector, &existingProvider, &previous)
	if lookupErr != nil && lookupErr != sql.ErrNoRows {
		return fmt.Errorf("lookup Integration connection requirement: %w", lookupErr)
	}
	// Logical keys are stable identities. A manifest change must never give a
	// different adapter access to credentials stored under the old binding.
	if lookupErr == nil && (existingConnector != requirement.ConnectorKey || existingProvider != requirement.ProviderKey) {
		return fmt.Errorf("Integration connection %q is bound to a different connector or provider", requirement.Key)
	}
	if lookupErr == nil && s.capture.Reserved(requirement.Key) && createdBy != "manifest" {
		return capture.ErrDenied
	}
	if lookupErr == nil {
		var managed map[string]any
		if err := json.Unmarshal([]byte(configJSON), &managed); err != nil || managed == nil {
			return fmt.Errorf("invalid saved configuration for Integration connection %q", requirement.Key)
		}
		if createdBy != "manifest" {
			// Validate the operator's actual configuration without layering new
			// manifest values onto it or rewriting the operator's connection.
			config = managed
			requirement.Name = name
		} else {
			for key, value := range managed {
				config[key] = value
			}
		}
		if strings.TrimSpace(name) != "" && strings.TrimSpace(requirement.Name) == "" {
			requirement.Name = name
		}
		if strings.TrimSpace(status) != "" {
			requirement.Status = status
		}
	}
	if strings.TrimSpace(requirement.Status) == "" {
		requirement.Status = "configured"
		if providerAvailable {
			requirement.Status = defaultConnectionStatus(provider.Descriptor(), config)
		}
	}
	if !validConnectionStatus(requirement.Status) {
		return fmt.Errorf("Integration connection %q has invalid status %q", requirement.Key, requirement.Status)
	}
	secretRefs := map[string]string{}
	if strings.TrimSpace(secretRefsJSON) != "" {
		if err := json.Unmarshal([]byte(secretRefsJSON), &secretRefs); err != nil {
			return fmt.Errorf("decode Integration connection %q secret references: %w", requirement.Key, err)
		}
	}
	if s.capture.Reserved(requirement.Key) {
		if err := s.capture.ValidateTarget(requirement.ConnectorKey, config, len(secretRefs)); err != nil {
			return err
		}
	} else if err := capture.RejectReservedDestination(requirement.ConnectorKey, config); err != nil {
		return err
	}
	normalized, err := normalizeProviderConnection(provider, connector.Connection{
		Key: requirement.Key, TenantID: requirement.TenantID, ConnectorKey: requirement.ConnectorKey,
		ProviderKey: requirement.ProviderKey, Name: requirement.Name, Status: requirement.Status, Config: config, SecretRefs: secretRefs,
	}, requirement.Status == "active" || requirement.Status == "inactive")
	if err != nil {
		return fmt.Errorf("validate Integration connection %q: %w", requirement.Key, err)
	}
	if lookupErr == nil && createdBy != "manifest" {
		return nil
	}
	config = normalized.Config
	payload, err := json.Marshal(config)
	if err != nil {
		return fmt.Errorf("encode Integration connection %q config: %w", requirement.Key, err)
	}
	now := time.Now().UTC().UnixMilli()
	if lookupErr == nil {
		if name == requirement.Name && status == requirement.Status && configJSON == string(payload) {
			return nil
		}
		now = max(now, previous+1)
		update, updateArgs, buildErr := query.NewUpdateBuilder(s.dialect, "_integration_connections").
			Set("name", requirement.Name).Set("status", requirement.Status).Set("config_json", string(payload)).Set("updated_at", now).
			Where(query.And(subjectRowsWriteAllowed(s.subjectLifecycle, s.dialect, requirement.TenantID, "_integration_connections", ownerID("connection_", requirement.TenantID, requirement.Key)), query.Equal("tenant_id", requirement.TenantID), query.Equal("connection_key", requirement.Key),
				query.Equal("connector_key", existingConnector), query.Equal("provider_key", existingProvider),
				query.Equal("created_by", "manifest"), query.Equal("updated_at", previous))).Build()
		if buildErr != nil {
			return fmt.Errorf("build Integration connection requirement update: %w", buildErr)
		}
		result, err := s.database.ExecContext(ctx, update, updateArgs...)
		if err != nil {
			return fmt.Errorf("update Integration connection requirement: %w", err)
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return fmt.Errorf("Integration connection %q changed during synchronization", requirement.Key)
		}
		return nil
	}
	revision, err := newCredentialRevision()
	if err != nil {
		return err
	}
	insert, insertArgs, err := query.NewInsertBuilder(s.dialect, "_integration_connections").
		Columns("connection_key", "tenant_id", "connector_key", "provider_key", "name", "status", "config_json", "secret_refs_json", "credential_revision", "created_by", "created_at", "updated_at").
		Values(requirement.Key, requirement.TenantID, requirement.ConnectorKey, requirement.ProviderKey, requirement.Name, requirement.Status, string(payload), `{}`, revision, "manifest", now, now).Build()
	if err != nil {
		return fmt.Errorf("build Integration connection requirement insert: %w", err)
	}
	if _, err := s.database.ExecContext(ctx, insert, insertArgs...); err != nil {
		return fmt.Errorf("insert Integration connection requirement: %w", err)
	}
	return nil
}

func validConnectionStatus(status string) bool {
	switch strings.TrimSpace(status) {
	case "configured", "active", "inactive", "error", "revoked":
		return true
	default:
		return false
	}
}

func defaultConnectionStatus(descriptor connector.ProviderDescriptor, config map[string]any) string {
	if descriptor.StartupActivation != connector.StartupActivationDefaultSafe || len(descriptor.SecretFields) > 0 {
		return "configured"
	}
	for _, field := range descriptor.ConfigFields {
		if field.Required {
			value, present := config[field.Key]
			if !present || value == nil || strings.TrimSpace(fmt.Sprint(value)) == "" {
				return "configured"
			}
		}
	}
	return "active"
}
