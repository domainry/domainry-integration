package schema

import (
	"fmt"

	"github.com/domainry/domainry-integration-sdk/modulehost"
	ormdialect "github.com/domainry/domainry-orm/dialect"
	ormschema "github.com/domainry/domainry-orm/schema"
)

const SchemaVersion uint = 1

func SchemaMigrations(driver, schema string) ([]modulehost.SchemaMigration, error) {
	parsed, err := ormdialect.Parse(driver)
	if err != nil {
		return nil, fmt.Errorf("Integration database driver %q is unsupported: %w", driver, err)
	}
	dialect, err := ormdialect.New(parsed.Name())
	if err != nil {
		return nil, err
	}
	renderer := dialect.WithSchema(schema)
	builders := []*ormschema.TableBuilder{
		table(renderer, IntegrationResourceTable, scope("tenant_id"), key("connection_key"), key("provider"), key("resource_hash"), integer("revision"), key("message_id"), key("command_hash"), key("object_key"), key("record_id"), key("resource_kind"), key("external_id"), key("parent_hash"), key("actor_id"), key("source_id"), key("status"), timestamp("created_at")).Unique("tenant_id", "connection_key", "resource_hash", "revision").Unique("tenant_id", "message_id"),
		table(renderer, IntegrationScenarioTable, scope("tenant_id"), key("connection_key"), key("state_key"), integer("revision"), text("value_json"), timestamp("expires_at")).Unique("tenant_id", "connection_key", "state_key"),
		table(renderer, IntegrationExecutionBoundaryTable, key("installation_key"), key("boundary_hash")).Unique("installation_key"),
		connectionsTable(renderer), providerAccountRoutesTable(renderer), providerConnectionLeasesTable(renderer), providerInboxTable(renderer), providerMetricWindowsTable(renderer), providerWakeReceiptsTable(renderer), providerRateLimitsTable(renderer), providerRunsTable(renderer),
		secretMaterialsTable(renderer), secretsTable(renderer), externalIdentitiesTable(renderer),
		invocationsTable(renderer), eventsTable(renderer),
		webhookNoncesTable(renderer), webhookSubscriptionsTable(renderer),
		webPushSubscriptionsTable(renderer), connectionAccountsTable(renderer),
	}
	statements := make([]string, 0, len(builders)+len(indexes())+2)
	for _, builder := range builders {
		statement, _, err := builder.Build()
		if err != nil {
			return nil, fmt.Errorf("build Integration schema: %w", err)
		}
		statements = append(statements, statement)
	}
	oauth, err := oauthStatements(renderer)
	if err != nil {
		return nil, err
	}
	statements = append(statements, oauth...)
	ownerIndexes, err := ownerIndexStatements(renderer)
	if err != nil {
		return nil, err
	}
	statements = append(statements, ownerIndexes...)
	return []modulehost.SchemaMigration{{Version: SchemaVersion, Name: "create_integration_schema", Statements: statements}}, nil
}

func indexes() []struct {
	name, table string
	columns     []string
} {
	return []struct {
		name, table string
		columns     []string
	}{
		{"idx_integration_dev_expiry", IntegrationScenarioTable, []string{"tenant_id", "expires_at"}},
		{"idx_integration_capture_expiry", IntegrationInvocationsTable, []string{"tenant_id", "capture_expires_at"}},
		{"idx_integration_events_status", IntegrationEventsTable, []string{"tenant_id", "provider", "status"}},
		{"idx_integration_webhook_nonce_expiry", IntegrationWebhookNoncesTable, []string{"expires_at"}},
		{"idx_integration_webhook_subscription_connection", IntegrationWebhookSubscriptionsTable, []string{"tenant_id", "connection_key"}},
		{"idx_integration_credentials_status", IntegrationSecretsTable, []string{"tenant_id", "credential_type", "status"}},
		{"idx_integration_secret_connection", IntegrationSecretsTable, []string{"tenant_id", "connection_key", "secret_key"}},
		{"idx_integration_provider_account_connection", IntegrationProviderAccountRoutesTable, []string{"tenant_id", "connection_key", "status"}},
		{"idx_integration_provider_account_route", IntegrationProviderAccountRoutesTable, []string{"connector_key", "provider_key", "route_kind", "route_hash", "status", "route_bucket"}},
		{"idx_integration_provider_connection_lease_expiry", IntegrationProviderConnectionLeasesTable, []string{"lease_expires_at"}},
		{"idx_integration_provider_inbox_status", IntegrationProviderInboxTable, []string{"connector_key", "provider_key", "status", "received_at", "published_at", "route_bucket"}},
		{"idx_integration_provider_metric_window", IntegrationProviderMetricWindowsTable, []string{"metric_key", "window_started_at"}},
		{"idx_integration_provider_wake_completion", IntegrationProviderWakeReceiptsTable, []string{"connector_key", "provider_key", "status", "completed_at", "published_at"}},
		{"idx_integration_provider_wake_target", IntegrationProviderWakeReceiptsTable, []string{"tenant_id", "connection_key", "task_key", "status", "wake_sequence"}},
		{"idx_integration_provider_rate_window", IntegrationProviderRateLimitsTable, []string{"window_started_at"}},
		{"idx_integration_provider_run_due", IntegrationProviderRunsTable, []string{"run_kind", "status", "due_at", "lease_expires_at"}},
		{"idx_integration_provider_run_tenant_due", IntegrationProviderRunsTable, []string{"run_kind", "tenant_id", "due_at", "connection_key", "task_key", "status", "lease_expires_at"}},
		{"idx_integration_provider_run_trace", IntegrationProviderRunsTable, []string{"tenant_id", "trace_execution_id"}},
		{"idx_integration_external_identities_actor", IntegrationExternalIdentitiesTable, []string{"actor_id", "role_key"}},
		{"idx_web_push_subscription_user", IntegrationWebPushSubscriptionsTable, []string{"tenant_id", "user_id", "status"}},
		{"idx_integration_connection_account_owner", IntegrationConnectionAccountsTable, []string{"tenant_id", "scope", "owner_user_id", "connection_key"}},
	}
}

func ownerIndexStatements(renderer modulehost.Dialect) ([]string, error) {
	statements := make([]string, 0, len(indexes()))
	for _, spec := range indexes() {
		builder := ormschema.NewIndex(renderer, spec.name, spec.table).Columns(spec.columns...)
		statement, _, err := builder.Build()
		if err != nil {
			return nil, fmt.Errorf("build Integration index %s: %w", spec.name, err)
		}
		statements = append(statements, statement)
	}
	return statements, nil
}

func table(renderer modulehost.Dialect, name string, columns ...ormschema.ColumnDefinition) *ormschema.TableBuilder {
	physical := req("id", ormschema.BigInt()).AutoIncrement()
	return ormschema.NewTable(renderer, name).Columns(append([]ormschema.ColumnDefinition{physical}, columns...)...).PrimaryKey("id")
}

func req(name string, kind ormschema.ColumnType) ormschema.ColumnDefinition {
	return ormschema.Column(name, kind).NotNull()
}
func opt(name string, kind ormschema.ColumnType) ormschema.ColumnDefinition {
	return ormschema.Column(name, kind)
}
func key(name string) ormschema.ColumnDefinition   { return req(name, ormschema.TextKey(191)) }
func scope(name string) ormschema.ColumnDefinition { return req(name, ormschema.TextKey(191)) }
func optionalScope(name string) ormschema.ColumnDefinition {
	return req(name, ormschema.TextKey(191)).DefaultValue("")
}
func text(name string) ormschema.ColumnDefinition      { return req(name, ormschema.LongText()) }
func integer(name string) ormschema.ColumnDefinition   { return req(name, ormschema.BigInt()) }
func timestamp(name string) ormschema.ColumnDefinition { return req(name, ormschema.BigInt()) }
func optionalTimestamp(name string) ormschema.ColumnDefinition {
	return req(name, ormschema.BigInt()).DefaultValue(0)
}

func connectionsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationConnectionsTable, scope("connection_key"), scope("tenant_id"), scope("connector_key"), key("provider_key"), opt("name", ormschema.Text()), key("status"), text("config_json"), text("secret_refs_json"), opt("granted_scopes_json", ormschema.LongText()), opt("credential_revision", ormschema.TextKey(128)), opt("created_by", ormschema.TextKey(255)), timestamp("created_at"), timestamp("updated_at")).Unique("tenant_id", "connection_key")
}

func connectionAccountsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationConnectionAccountsTable, scope("tenant_id"), scope("connection_key"), req("scope", ormschema.TextKey(32)), req("owner_user_id", ormschema.TextKey(191)), key("created_by"), timestamp("created_at"), timestamp("updated_at")).Unique("tenant_id", "connection_key")
}

func providerAccountRoutesTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationProviderAccountRoutesTable,
		scope("tenant_id"), scope("connection_key"), req("connector_key", ormschema.TextKey(64)), req("provider_key", ormschema.TextKey(64)),
		req("subject_hash", ormschema.TextKey(64)), req("route_kind", ormschema.TextKey(32)), req("route_hash", ormschema.TextKey(64)), integer("route_bucket"), req("status", ormschema.TextKey(32)),
		timestamp("created_at"), timestamp("updated_at"),
	).Unique("tenant_id", "connection_key", "route_kind", "route_hash")
}

func providerInboxTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationProviderInboxTable,
		scope("tenant_id"), scope("connector_key"), key("provider_key"), scope("ingress_connection_key"),
		key("external_id"), key("route_kind"), key("route_hash"), integer("route_bucket"), text("payload_json"),
		key("status"), integer("routed_count"), timestamp("received_at"), optionalTimestamp("published_at"), timestamp("updated_at"),
	).Unique("tenant_id", "provider_key", "ingress_connection_key", "external_id")
}

func providerMetricWindowsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationProviderMetricWindowsTable,
		scope("tenant_id"), req("metric_key", ormschema.TextKey(64)), integer("shard"),
		timestamp("window_started_at"), integer("event_count"), timestamp("updated_at"),
	).Unique("metric_key", "window_started_at", "shard")
}

func providerWakeReceiptsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationProviderWakeReceiptsTable,
		scope("tenant_id"), integer("inbox_id"), scope("connector_key"), key("provider_key"),
		scope("connection_key"), scope("task_key"), integer("wake_sequence"), key("status"),
		optionalTimestamp("published_at"), timestamp("received_at"), optionalTimestamp("completed_at"), timestamp("created_at"), timestamp("updated_at"),
	).Unique("tenant_id", "inbox_id", "connection_key", "task_key")
}

func providerConnectionLeasesTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationProviderConnectionLeasesTable,
		scope("tenant_id"), scope("connection_key"), key("lease_owner"),
		optionalTimestamp("lease_expires_at"), integer("fencing_token"), timestamp("updated_at"),
	).Unique("tenant_id", "connection_key")
}

func providerRateLimitsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationProviderRateLimitsTable,
		scope("tenant_id"), req("scope_kind", ormschema.TextKey(32)), key("scope_key"),
		timestamp("window_started_at"), integer("used_count"), timestamp("updated_at"),
	).Unique("scope_kind", "scope_key")
}

func providerRunsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationProviderRunsTable,
		scope("tenant_id"), req("run_kind", ormschema.TextKey(32)), scope("run_key"),
		scope("connector_key"), scope("provider_key"), scope("connection_key"), scope("task_key"),
		integer("state_version"), key("operation_key"), key("contract_sha256"), text("payload_json"),
		req("trace_execution_id", ormschema.TextKey(191)).DefaultValue(""), req("trace_context", ormschema.Text()).DefaultValue("{}"), integerWithDefault("trace_attempt", 0),
		opt("progress_json", ormschema.Text()), req("status", ormschema.TextKey(32)), key("last_error_code"), integer("attempt_count"), timestamp("due_at"), optionalTimestamp("last_success_at"), integerWithDefault("wake_sequence", 0),
		key("lease_owner"), optionalTimestamp("lease_expires_at"), integer("fencing_token"), timestamp("created_at"), timestamp("updated_at"),
	).Unique("tenant_id", "run_kind", "connection_key", "run_key")
}

func integerWithDefault(name string, value int64) ormschema.ColumnDefinition {
	return req(name, ormschema.BigInt()).DefaultValue(value)
}

func secretMaterialsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationSecretMaterialsTable, scope("tenant_id"), scope("secret_key"), text("ciphertext"), timestamp("created_at"), timestamp("updated_at")).Unique("tenant_id", "secret_key")
}

func secretsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationSecretsTable,
		scope("secret_key"), scope("tenant_id"), req("credential_type", ormschema.TextKey(32)), key("kind"), key("status"),
		optionalScope("connection_key"),
		opt("name", ormschema.Text()), opt("description", ormschema.Text()), opt("value_ref", ormschema.Text()), opt("fingerprint", ormschema.TextKey(255)),
		opt("display_prefix", ormschema.TextKey(255)), opt("lookup_hash", ormschema.TextKey(255)), opt("actor_id", ormschema.TextKey(255)), opt("role_key", ormschema.TextKey(255)), text("scopes_json"),
		opt("created_by", ormschema.TextKey(255)), timestamp("created_at"), timestamp("updated_at"), optionalTimestamp("disabled_at"), optionalTimestamp("expires_at"), optionalTimestamp("rotated_at"), optionalTimestamp("revoked_at"), optionalTimestamp("last_used_at"), optionalTimestamp("last_tested_at"), key("last_test_status"), text("last_test_error"),
	).Unique("tenant_id", "secret_key").Unique("lookup_hash")
}

func externalIdentitiesTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationExternalIdentitiesTable, scope("identity_key"), scope("tenant_id"), key("provider"), scope("external_subject"), key("external_subject_type"), opt("external_name", ormschema.Text()), opt("external_organization", ormschema.Text()), opt("external_department", ormschema.Text()), opt("external_group", ormschema.Text()), opt("external_bot_id", ormschema.Text()), key("actor_id"), key("role_key"), key("status"), optionalTimestamp("last_resolved_at"), key("created_by"), timestamp("created_at"), timestamp("updated_at"), optionalTimestamp("disabled_at")).Unique("tenant_id", "identity_key").Unique("tenant_id", "provider", "external_subject")
}

func invocationsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationInvocationsTable, scope("invocation_id"), scope("tenant_id"), scope("connector_key"), key("provider_key"), opt("connection_key", ormschema.TextKey(191)), key("operation"), key("status"), integer("duration_ms"), opt("request_ref", ormschema.Text()), opt("response_ref", ormschema.Text()), opt("error", ormschema.Text()), opt("event_id", ormschema.TextKey(255)), opt("object_key", ormschema.TextKey(255)), opt("record_id", ormschema.TextKey(255)), opt("workflow_execution_id", ormschema.TextKey(255)), text("metadata_json"), optionalTimestamp("capture_expires_at"), timestamp("created_at"), timestamp("updated_at")).Unique("invocation_id")
}

func eventsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationEventsTable, scope("event_id"), scope("tenant_id"), scope("provider"), scope("connection_key"), key("receipt_hash"), scope("event_type"), scope("external_id"), key("status"), text("payload_json"), key("mapping_key"), key("target_type"), text("execution_json"), opt("error", ormschema.Text()), integer("attempt_count"), optionalTimestamp("next_retry_at"), optionalTimestamp("last_attempt_at"), key("lease_owner"), optionalTimestamp("lease_expires_at"), integer("fencing_token"), timestamp("received_at"), timestamp("updated_at")).Unique("event_id").Unique("tenant_id", "provider", "connection_key", "external_id").Unique("tenant_id", "provider", "receipt_hash")
}

func webhookNoncesTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationWebhookNoncesTable, scope("tenant_id"), scope("connector_key"), scope("nonce"), timestamp("request_timestamp"), timestamp("created_at"), timestamp("expires_at")).Unique("tenant_id", "connector_key", "nonce")
}

func webhookSubscriptionsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationWebhookSubscriptionsTable, scope("subscription_key"), scope("tenant_id"), opt("name", ormschema.Text()), scope("connector_key"), scope("connection_key"), text("event_types_json"), key("status"), opt("description", ormschema.Text()), key("created_by"), timestamp("created_at"), timestamp("updated_at"), optionalTimestamp("disabled_at")).Unique("tenant_id", "subscription_key")
}

func webPushSubscriptionsTable(r modulehost.Dialect) *ormschema.TableBuilder {
	return table(r, IntegrationWebPushSubscriptionsTable, scope("subscription_id"), scope("tenant_id"), scope("user_id"), key("endpoint_hash"), text("endpoint"), text("p256dh"), text("auth_secret"), key("status"), timestamp("expires_at"), timestamp("created_at"), timestamp("updated_at"), optionalTimestamp("revoked_at")).Unique("subscription_id").Unique("tenant_id", "endpoint_hash")
}
