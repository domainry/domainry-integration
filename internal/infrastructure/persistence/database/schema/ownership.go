package schema

import "github.com/domainry/domainry-foundation/schemaownership"

const (
	MigrationOwner                           = "integration"
	IntegrationResourceTable                 = "_integration_resource_links"
	IntegrationScenarioTable                 = "_integration_development_state"
	IntegrationExecutionBoundaryTable        = "_integration_execution_boundary"
	IntegrationConnectionAccountsTable       = "_integration_connection_accounts"
	IntegrationConnectionsTable              = "_integration_connections"
	IntegrationEventsTable                   = "_integration_events"
	IntegrationExternalIdentitiesTable       = "_integration_external_identities"
	IntegrationInvocationsTable              = "_integration_invocations"
	IntegrationOAuthApplicationsTable        = "_integration_oauth_applications"
	IntegrationOAuthSessionsTable            = "_integration_oauth_sessions"
	IntegrationProviderAccountRoutesTable    = "_integration_provider_account_routes"
	IntegrationProviderConnectionLeasesTable = "_integration_provider_connection_leases"
	IntegrationProviderInboxTable            = "_integration_provider_inbox"
	IntegrationProviderMetricWindowsTable    = "_integration_provider_metric_windows"
	IntegrationProviderWakeReceiptsTable     = "_integration_provider_wake_receipts"
	IntegrationProviderRateLimitsTable       = "_integration_provider_rate_limits"
	IntegrationProviderRunsTable             = "_integration_provider_runs"
	IntegrationSecretMaterialsTable          = "_integration_secret_materials"
	IntegrationSecretsTable                  = "_integration_secrets"
	IntegrationWebhookNoncesTable            = "_integration_webhook_nonces"
	IntegrationWebhookSubscriptionsTable     = "_integration_webhook_subscriptions"
	IntegrationWebPushSubscriptionsTable     = "_integration_web_push_subscriptions"
)

var tableOwnership = []schemaownership.Table{
	{Name: IntegrationResourceTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant, RetentionClass: schemaownership.RetentionProduct, PrimaryKey: []string{"id"}, BoundedQueryPath: "tenant and connection resource revision or committed message", DeletionPolicy: "release on business unlink, remove with tenant"},
	{Name: IntegrationScenarioTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"}, BoundedQueryPath: "single tenant, connection and resource or command key", DeletionPolicy: "development only, bounded snapshots and replies expire after 24 hours or reset"},
	{Name: IntegrationExecutionBoundaryTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeInstallation,
		RetentionClass: schemaownership.RetentionProduct, PrimaryKey: []string{"id"}, BoundedQueryPath: "singleton installation key", DeletionPolicy: "immutable until the entire installation is removed"},
	{
		Name: IntegrationConnectionAccountsTable, Owner: MigrationOwner, Kind: schemaownership.KindRelation, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionUserErase, PrimaryKey: []string{"id"},
		BoundedQueryPath: "tenant/connection identity and tenant/scope/owner/connection account index",
		DeletionPolicy:   "account revocation preserves terminal ownership state; connection deletion and subject erasure remove or anonymize the owner-scoped account",
	},
	{
		Name: IntegrationConnectionsTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionProduct, PrimaryKey: []string{"id"},
		BoundedQueryPath: "tenant/connection-key identity and bounded tenant connection listing",
		DeletionPolicy:   "explicit connection deletion removes the row; subject erasure revokes and redacts personal connection configuration and embedded OAuth grants",
	},
	{
		Name: IntegrationEventsTable, Owner: MigrationOwner, Kind: schemaownership.KindEntity, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"}, EntityIDColumn: "event_id", EntityIDPrefix: "intevt", BusinessKey: []string{"event_id"},
		BoundedQueryPath: "tenant event identity, provider/external idempotency identity, bounded status listing and fenced retry claims",
		DeletionPolicy:   "terminal inbound events follow operational retention; subject erasure redacts payload and cancels eligible subject-linked work",
	},
	{
		Name: IntegrationExternalIdentitiesTable, Owner: MigrationOwner, Kind: schemaownership.KindRelation, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionUserErase, PrimaryKey: []string{"id"},
		BoundedQueryPath: "tenant identity key or tenant/provider/external-subject identity plus actor index",
		DeletionPolicy:   "explicit disable preserves non-sensitive mapping state; subject erasure removes actor-owned external identities",
	},
	{
		Name: IntegrationInvocationsTable, Owner: MigrationOwner, Kind: schemaownership.KindEntity, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"}, EntityIDColumn: "invocation_id", EntityIDPrefix: "intinv", BusinessKey: []string{"invocation_id"},
		BoundedQueryPath: "tenant invocation identity and bounded connector/status/time, request, event or business-resource lookups",
		DeletionPolicy:   "terminal invocation evidence follows operational retention; subject erasure redacts references, errors and metadata after active work is fenced",
	},
	{
		Name: IntegrationOAuthApplicationsTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionProduct, PrimaryKey: []string{"id"},
		BoundedQueryPath: "exact tenant/application-key identity",
		DeletionPolicy:   "OAuth application configuration follows explicit application replacement or removal and installation retention",
	},
	{
		Name: IntegrationOAuthSessionsTable, Owner: MigrationOwner, Kind: schemaownership.KindEntity, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"}, EntityIDColumn: "session_id", EntityIDPrefix: "oauthsess", BusinessKey: []string{"session_id"},
		BoundedQueryPath: "globally unique state hash or exact tenant/user/session identity with expiry checks",
		DeletionPolicy:   "consumed and expired authorization sessions are TTL-eligible; subject erasure removes user sessions after active exchange fencing",
	},
	{
		Name: IntegrationProviderAccountRoutesTable, Owner: MigrationOwner, Kind: schemaownership.KindRelation, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionUserErase, PrimaryKey: []string{"id"},
		BoundedQueryPath: "tenant/connection routes and connector/provider/kind/hash/status/bucket push routing index",
		DeletionPolicy:   "connection deletion and subject erasure remove account routes; inactive or revoked connections make routes ineligible for ingress",
	},
	{
		Name: IntegrationProviderConnectionLeasesTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"},
		BoundedQueryPath: "exact tenant/connection identity and expired lease cleanup index",
		DeletionPolicy:   "leases are released after execution, expire after the bounded worker lease, and are removed with personal connections",
	},
	{
		Name: IntegrationProviderInboxTable, Owner: MigrationOwner, Kind: schemaownership.KindIdempotency, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"},
		BoundedQueryPath: "ingress tenant/provider/external event identity and indexed provider/status/received time-window observation",
		DeletionPolicy:   "deduplication receipts retain only hashed account routes and bounded normalized payload until technical TTL expiry",
	},
	{
		Name: IntegrationProviderMetricWindowsTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"},
		BoundedQueryPath: "platform metric key and five-minute window range with fixed write shards",
		DeletionPolicy:   "aggregate counters contain no account or provider payload and windows older than seven days are purged by the provider worker",
	},
	{
		Name: IntegrationProviderWakeReceiptsTable, Owner: MigrationOwner, Kind: schemaownership.KindIdempotency, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"},
		BoundedQueryPath: "tenant/connection/task wake sequence identity and provider/status/time completion indexes",
		DeletionPolicy:   "receipts retain only task routing identity and timestamps; connection deletion and subject erasure remove matching receipts, and the provider worker purges completed or abandoned receipts after seven days",
	},
	{
		Name: IntegrationProviderRateLimitsTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"},
		BoundedQueryPath: "exact scope-kind/scope-key rate bucket identity and expired window cleanup index",
		DeletionPolicy:   "minute counters contain no provider payload or user identity and expire after the bounded rate window",
	},
	{
		Name: IntegrationProviderRunsTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"},
		BoundedQueryPath: "tenant/run-kind/connection/run identity and bounded status/due/lease worker claims",
		DeletionPolicy:   "terminal provider runs follow operational replay retention; subject erasure cancels and redacts subject-linked active work",
	},
	{
		Name: IntegrationSecretMaterialsTable, Owner: MigrationOwner, Kind: schemaownership.KindDependent, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionUserErase, PrimaryKey: []string{"id"},
		BoundedQueryPath: "exact tenant/secret-key identity",
		DeletionPolicy:   "rotation replaces ciphertext in place; credential deletion, connection-account erasure and subject erasure physically remove encrypted material",
	},
	{
		Name: IntegrationSecretsTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionUserErase, PrimaryKey: []string{"id"},
		BoundedQueryPath: "tenant/secret-key identity, global lookup hash, credential status and tenant/connection ownership indexes",
		DeletionPolicy:   "revocation preserves non-secret credential status; explicit deletion and subject erasure remove owned metadata after active-use fencing",
	},
	{
		Name: IntegrationWebhookNoncesTable, Owner: MigrationOwner, Kind: schemaownership.KindIdempotency, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionTechnicalTTL, PrimaryKey: []string{"id"},
		BoundedQueryPath: "tenant/connector/nonce replay identity and expiry index",
		DeletionPolicy:   "expired replay nonces are physically purged after the webhook verification window",
	},
	{
		Name: IntegrationWebhookSubscriptionsTable, Owner: MigrationOwner, Kind: schemaownership.KindState, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionProduct, PrimaryKey: []string{"id"},
		BoundedQueryPath: "tenant/subscription identity and tenant/connection index",
		DeletionPolicy:   "explicit subscription removal deletes the row; subject erasure disables and redacts subject-linked subscription metadata",
	},
	{
		Name: IntegrationWebPushSubscriptionsTable, Owner: MigrationOwner, Kind: schemaownership.KindEntity, TenantScope: schemaownership.ScopeTenant,
		RetentionClass: schemaownership.RetentionUserErase, PrimaryKey: []string{"id"}, EntityIDColumn: "subscription_id", EntityIDPrefix: "pushsub", BusinessKey: []string{"subscription_id"},
		BoundedQueryPath: "tenant/subscription or endpoint-hash identity and tenant/user/status index",
		DeletionPolicy:   "revocation and expiry terminate delivery; explicit removal and subject erasure physically delete user subscriptions",
	},
}

func SchemaOwnership() []schemaownership.Table {
	return schemaownership.Clone(tableOwnership)
}

func OwnedTables() []string {
	return schemaownership.Names(SchemaOwnership())
}
