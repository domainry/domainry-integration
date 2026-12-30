package integration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	connector "github.com/domainry/domainry-connector-sdk"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	metadatasdk "github.com/domainry/domainry-metadata-sdk"
)

const (
	integrationConnectorDefinitionKind    = "integration_connector"
	integrationEventMappingDefinitionKind = "integration_event_mapping"
	integrationConnectorSchemaVersion     = "domainry-integration-connector-v1"
	integrationEventMappingSchemaVersion  = "domainry-integration-event-mapping-v1"
	integrationConnectorSource            = "integration_connector_catalog"
)

// LoadedProvider describes only an executable adapter from the host registry.
// An operation named test_connection does not establish this SDK capability.
type LoadedProvider struct {
	connector.ProviderDescriptor
	SupportsProbe bool
	OAuthScopes   *ScopeRequirements
}

// Alternatives are ORed. Within each alternative all scopes are required.
// Missing entries mean unknown, including for operations without OAuth metadata.
type ScopeRequirements struct {
	Probe      [][]string            `json:"probe,omitempty"`
	Operations map[string][][]string `json:"operations,omitempty"`
}

// SyncConnectorCatalog publishes the complete Connectors catalog with the
// executable provider overlay as one source-owned shared Definition snapshot.
func SyncConnectorCatalog(ctx context.Context, definitions metadatasdk.DefinitionStore, catalog []connector.ConnectorDefinition, descriptors []LoadedProvider) error {
	if definitions == nil {
		return fmt.Errorf("Integration shared Definition store is unavailable")
	}
	type connectorDocument struct {
		name    string
		payload map[string]any
	}
	documents := make(map[string]connectorDocument, len(catalog))
	for _, definition := range catalog {
		key := strings.TrimSpace(definition.Key)
		if key == "" || !json.Valid(definition.Payload) {
			return fmt.Errorf("Integration connector catalog contains an invalid definition")
		}
		var payload map[string]any
		if err := json.Unmarshal(definition.Payload, &payload); err != nil {
			return fmt.Errorf("decode Integration connector %s: %w", key, err)
		}
		// Only the host overlay below may advertise an executable provider.
		if listed, ok := payload["providers"].([]any); ok {
			for _, entry := range listed {
				if item, ok := entry.(map[string]any); ok {
					item["registered"] = false
					delete(item, "supports_connection_probe")
					delete(item, "oauth_scope_requirements")
					delete(item, "operation_contracts")
				}
			}
		}
		documents[key] = connectorDocument{name: strings.TrimSpace(definition.Name), payload: payload}
	}
	grouped := map[string][]LoadedProvider{}
	for _, descriptor := range descriptors {
		if err := descriptor.Validate(); err != nil {
			return fmt.Errorf("validate Integration provider descriptor: %w", err)
		}
		grouped[descriptor.ConnectorKey] = append(grouped[descriptor.ConnectorKey], descriptor)
	}
	for key, values := range grouped {
		document, found := documents[key]
		if !found {
			document = connectorDocument{name: key, payload: map[string]any{"key": key, "type": "connector", "name": key, "source": "integration-provider", "lifecycle_status": "active"}}
		}
		providers, operations := providerCatalogOverlay(values)
		document.payload["providers"], document.payload["operations"] = providers, operations
		documents[key] = document
	}
	keys := make([]string, 0, len(documents))
	for key := range documents {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	snapshot := metadatasdk.ProjectionSnapshot{
		Owner: metadatasdk.DefinitionOwnerIntegration, SchemaVersion: integrationConnectorSchemaVersion,
		SourceKind: integrationConnectorSource, SourceID: integrationConnectorSource, Name: "Integration connector catalog",
		Definitions: make([]metadatasdk.Definition, 0, len(keys)),
	}
	for _, key := range keys {
		document := documents[key]
		payload, err := json.Marshal(document.payload)
		if err != nil {
			return fmt.Errorf("encode Integration connector %s: %w", key, err)
		}
		digest := sha256.Sum256(payload)
		name := strings.TrimSpace(document.name)
		if name == "" {
			name = key
		}
		snapshot.Definitions = append(snapshot.Definitions, metadatasdk.Definition{
			Owner: metadatasdk.DefinitionOwnerIntegration, ResourceType: integrationConnectorDefinitionKind, ResourceKey: key,
			Name: name, Payload: payload, SchemaVersion: integrationConnectorSchemaVersion, SchemaHash: hex.EncodeToString(digest[:]),
			SourceKind: integrationConnectorSource, SourceID: integrationConnectorSource, PublishedBy: "integration_catalog",
		})
	}
	revisionPayload, err := json.Marshal(snapshot.Definitions)
	if err != nil {
		return fmt.Errorf("encode Integration connector catalog revision: %w", err)
	}
	revision := sha256.Sum256(revisionPayload)
	snapshot.SchemaVersion = integrationConnectorSchemaVersion + "-" + hex.EncodeToString(revision[:16])
	for index := range snapshot.Definitions {
		snapshot.Definitions[index].SchemaVersion = snapshot.SchemaVersion
	}
	return definitions.ReplaceSourceSnapshot(ctx, snapshot)
}

func providerCatalogOverlay(descriptors []LoadedProvider) ([]map[string]any, []map[string]any) {
	sort.Slice(descriptors, func(i, j int) bool { return descriptors[i].ProviderKey < descriptors[j].ProviderKey })
	providers := make([]map[string]any, 0, len(descriptors))
	operationsByKey := map[string]map[string]any{}
	for _, descriptor := range descriptors {
		operationKeys := make([]string, 0, len(descriptor.Operations))
		// Connector-wide operations may combine multiple providers. Keep the
		// executable contract tied to the individual registered adapter.
		contracts := make(map[string]map[string]string, len(descriptor.Operations))
		for _, operation := range descriptor.Operations {
			operationKeys = append(operationKeys, operation.Key)
			contracts[operation.Key] = map[string]string{"mode": string(operation.Mode), "contract_sha256": operation.ContractSHA256}
			if _, found := operationsByKey[operation.Key]; !found {
				operationsByKey[operation.Key] = map[string]any{
					"key": operation.Key, "execution_mode": string(operation.Mode), "side_effect": string(operation.Reliability.Effect),
					"idempotency_supported": operation.Reliability.Idempotency.Strategy != connector.IdempotencyNone,
				}
			}
		}
		sort.Strings(operationKeys)
		provider := map[string]any{
			"key": descriptor.ProviderKey, "name": descriptor.ProviderKey,
			"registered": true, "supports_connection_probe": descriptor.SupportsProbe,
			"provider_revision": descriptor.ProviderRevision, "config_fields": descriptor.ConfigFields,
			"secret_fields": descriptor.SecretFields, "operation_keys": operationKeys, "operation_contracts": contracts, "startup_activation": descriptor.StartupActivation,
		}
		if descriptor.OAuthScopes != nil {
			provider["oauth_scope_requirements"] = descriptor.OAuthScopes
		}
		providers = append(providers, provider)
	}
	operationKeys := make([]string, 0, len(operationsByKey))
	for key := range operationsByKey {
		operationKeys = append(operationKeys, key)
	}
	sort.Strings(operationKeys)
	operations := make([]map[string]any, 0, len(operationKeys))
	for _, key := range operationKeys {
		operations = append(operations, operationsByKey[key])
	}
	return providers, operations
}

func SynchronizeEventMappingDefinitions(ctx context.Context, definitions metadatasdk.DefinitionStore, requirements []integrationmodel.EventMappingRequirement) error {
	if definitions == nil {
		return fmt.Errorf("Integration shared Definition store is unavailable")
	}
	byTenant := map[string][]integrationmodel.EventMappingRequirement{}
	for _, requirement := range requirements {
		if err := requirement.Validate(); err != nil {
			return err
		}
		tenantID := strings.TrimSpace(requirement.TenantID)
		byTenant[tenantID] = append(byTenant[tenantID], requirement)
	}
	for tenantID, tenantRequirements := range byTenant {
		sort.Slice(tenantRequirements, func(i, j int) bool { return tenantRequirements[i].Key < tenantRequirements[j].Key })
		snapshot := metadatasdk.ProjectionSnapshot{
			Owner: metadatasdk.DefinitionOwnerIntegration, SchemaVersion: integrationEventMappingSchemaVersion,
			SourceKind: "manifest_requirement", SourceID: tenantID, Name: "Integration event mappings",
		}
		for _, requirement := range tenantRequirements {
			if !requirement.Enabled {
				continue
			}
			payload, err := json.Marshal(requirement)
			if err != nil {
				return fmt.Errorf("encode Integration event mapping %q: %w", requirement.Key, err)
			}
			digest := sha256.Sum256(payload)
			snapshot.Definitions = append(snapshot.Definitions, metadatasdk.Definition{
				Owner: metadatasdk.DefinitionOwnerIntegration, ResourceType: integrationEventMappingDefinitionKind,
				ResourceKey: integrationEventMappingDefinitionKey(tenantID, requirement.Key), ObjectKey: tenantID, Name: requirement.Key,
				Payload: payload, SchemaVersion: integrationEventMappingSchemaVersion, SchemaHash: hex.EncodeToString(digest[:]),
				SourceKind: "manifest_requirement", SourceID: tenantID, PublishedBy: "integration_requirements",
			})
		}
		revisionPayload, err := json.Marshal(snapshot.Definitions)
		if err != nil {
			return fmt.Errorf("encode Integration event mapping revision for tenant %q: %w", tenantID, err)
		}
		revision := sha256.Sum256(revisionPayload)
		snapshot.SchemaVersion = integrationEventMappingSchemaVersion + "-" + hex.EncodeToString(revision[:16])
		for index := range snapshot.Definitions {
			snapshot.Definitions[index].SchemaVersion = snapshot.SchemaVersion
		}
		if err := definitions.ReplaceSourceSnapshot(ctx, snapshot); err != nil {
			return fmt.Errorf("replace Integration event mappings for tenant %q: %w", tenantID, err)
		}
	}
	return nil
}

func integrationEventMappingDefinitionKey(tenantID, key string) string {
	tenantHash := sha256.Sum256([]byte(strings.TrimSpace(tenantID)))
	keyHash := sha256.Sum256([]byte(strings.TrimSpace(key)))
	return "tenant:" + hex.EncodeToString(tenantHash[:8]) + ":event-mapping:" + hex.EncodeToString(keyHash[:16])
}

func listEventMappingDefinitions(ctx context.Context, definitions metadatasdk.DefinitionStore, tenantID string) ([]integrationmodel.EventMappingRequirement, error) {
	if definitions == nil {
		return nil, fmt.Errorf("Integration shared Definition store is unavailable")
	}
	values, err := definitions.List(ctx, metadatasdk.DefinitionQuery{
		Owner: metadatasdk.DefinitionOwnerIntegration, ResourceType: integrationEventMappingDefinitionKind, SourceID: strings.TrimSpace(tenantID),
	})
	if err != nil {
		return nil, err
	}
	result := make([]integrationmodel.EventMappingRequirement, 0, len(values))
	for _, value := range values {
		var mapping integrationmodel.EventMappingRequirement
		if err := json.Unmarshal(value.Payload, &mapping); err != nil {
			return nil, fmt.Errorf("decode Integration event mapping Definition %q: %w", value.ResourceKey, err)
		}
		if mapping.TenantID != strings.TrimSpace(tenantID) || !mapping.Enabled {
			return nil, fmt.Errorf("Integration event mapping Definition %q identity is invalid", value.ResourceKey)
		}
		result = append(result, mapping)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Key < result[j].Key })
	return result, nil
}
