// Package moduleassembly assembles Integration over host-owned infrastructure.
package moduleassembly

import (
	"context"
	"fmt"
	"maps"
	"os"
	"strings"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	shareddefinition "github.com/domainry/domainry-foundation/definition"
	foundationhttp "github.com/domainry/domainry-foundation/modulehttp"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
	"github.com/domainry/domainry-integration/internal/adapter/accountwrite"
	integrationsdkadapter "github.com/domainry/domainry-integration/internal/adapter/integrationsdk"
	integrationapplication "github.com/domainry/domainry-integration/internal/application/integration"
	integrationservice "github.com/domainry/domainry-integration/internal/domain/integration/service"
	integrationpersistence "github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/integration"
	databaseschema "github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/schema"
	googlequota "github.com/domainry/domainry-integration/internal/infrastructure/providerquota/googlecloud"
	integrationmonitoring "github.com/domainry/domainry-integration/internal/monitoring"
	"github.com/domainry/domainry-integration/internal/monitoringmodel"
	modulehttp "github.com/domainry/domainry-integration/internal/transport/http/module"
	metadatasdk "github.com/domainry/domainry-metadata-sdk"
)

type Options struct {
	InstallReleaseCheck          func(func(context.Context, string, string, string, string, []string) string)
	captureConfigError           error
	DevelopmentCapture           *DevelopmentCapture
	ConnectorCatalog             connector.DefinitionCatalog
	GoogleQuotaProjectID         string
	GoogleQuotaServices          []string
	GoogleQuotaCredentialsFile   string
	GoogleQuotaMonitoringBaseURL string
	GoogleQuotaTimeout           time.Duration
}

func OptionsFromEnvironment() Options {
	services := []string{}
	for _, raw := range strings.Split(os.Getenv("INTEGRATION_GOOGLE_QUOTA_SERVICES"), ",") {
		if value := strings.TrimSpace(raw); value != "" {
			services = append(services, value)
		}
	}
	timeout := 10 * time.Second
	if raw := strings.TrimSpace(os.Getenv("INTEGRATION_GOOGLE_QUOTA_TIMEOUT")); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil {
			timeout = parsed
		}
	}
	capture, err := CaptureFromEnvironment(os.Getenv)
	return Options{
		DevelopmentCapture: capture, captureConfigError: err,
		GoogleQuotaProjectID:       strings.TrimSpace(os.Getenv("INTEGRATION_GOOGLE_QUOTA_PROJECT_ID")),
		GoogleQuotaServices:        services,
		GoogleQuotaCredentialsFile: strings.TrimSpace(os.Getenv("INTEGRATION_GOOGLE_QUOTA_CREDENTIALS_FILE")),
		GoogleQuotaTimeout:         timeout,
	}
}

type Factory struct{ options Options }

func NewFactory(options ...Options) *Factory {
	var value Options
	if len(options) != 0 {
		value = options[0]
		if value.DevelopmentCapture != nil {
			frozen := *value.DevelopmentCapture
			frozen.Targets = maps.Clone(frozen.Targets)
			frozen.Grants = cloneGrants(frozen.Grants)
			frozen.Constructors = maps.Clone(frozen.Constructors)
			value.DevelopmentCapture = &frozen
		}
	}
	return &Factory{options: value}
}
func (*Factory) DeploymentMode() integrationsdk.DeploymentMode {
	return integrationsdk.DeploymentModeModule
}
func (f *Factory) OpenModule(ctx context.Context, application integrationsdk.ApplicationRef, host modulehost.Host) (integrationsdk.Binding, error) {
	options := f.options
	if c := options.DevelopmentCapture; c != nil && c.project {
		scoped, ok := host.(captureScopeHost)
		if !ok {
			return nil, fmt.Errorf("offline host lacks installation scope")
		}
		current, ok := host.(interface{ DevelopmentUsageSHA256() string })
		if !ok || current.DevelopmentUsageSHA256() != c.usageHash {
			return nil, fmt.Errorf("offline composition differs from the current project usage")
		}
		local := *c
		local.RuntimeID = application.RuntimeID
		_, local.TenantID = scoped.DevelopmentCaptureScope()
		options.DevelopmentCapture = &local
	}
	if err := authorizeCaptureHost(host, options.DevelopmentCapture); err != nil {
		return nil, err
	}
	return OpenHosted(ctx, application, host, integrationsdk.DeploymentModeModule, options)
}

func OpenHosted(ctx context.Context, application integrationsdk.ApplicationRef, host modulehost.Host, mode integrationsdk.DeploymentMode, configured ...Options) (integrationsdk.Binding, error) {
	var options Options
	if len(configured) > 0 {
		options = configured[0]
	}
	if options.captureConfigError != nil {
		return nil, options.captureConfigError
	}
	if err := application.Validate(); err != nil {
		return nil, err
	}
	if host == nil || host.Database() == nil || host.Dialect() == nil || host.Migrations() == nil || host.RuntimeTriggers() == nil {
		return nil, fmt.Errorf("Integration Module host is incomplete")
	}
	var base modulehost.ProviderRegistry
	var cipher modulehost.SecretMaterialCipher = offlineSecrets{}
	var resolver integrationpersistence.SecretReferenceResolver = offlineSecrets{}
	if c := options.DevelopmentCapture; c == nil || !c.Offline {
		base, cipher = host.Providers(), host.SecretCipher()
		if base == nil || cipher == nil {
			return nil, fmt.Errorf("Integration Module provider host is incomplete")
		}
	}
	providers, policy, err := captureRegistry(base, application.RuntimeID, options.DevelopmentCapture)
	if err != nil {
		return nil, err
	}
	migrations, err := databaseschema.SchemaMigrations(host.Migrations().Driver(), host.Migrations().Schema())
	if err != nil {
		return nil, err
	}
	if err := host.Migrations().ApplyOwnedMigrations(ctx, databaseschema.MigrationOwner, migrations); err != nil {
		return nil, fmt.Errorf("apply Integration Module migrations: %w", err)
	}
	if err := integrationpersistence.PinExecutionBoundary(ctx, host.Database(), host.Dialect(), application.RuntimeID, policy); err != nil {
		return nil, err
	}
	if err := integrationpersistence.ExpireCaptureSummaries(ctx, host.Database(), host.Dialect(), policy, time.Now()); err != nil {
		return nil, fmt.Errorf("expire development capture summaries: %w", err)
	}
	definitionKernel, err := shareddefinition.Open(ctx, application.RuntimeID, host.Database(), host.Dialect(), host.Migrations())
	if err != nil {
		return nil, fmt.Errorf("open Integration Definition persistence: %w", err)
	}
	definitions := metadatasdk.AdaptDefinitionStore(definitionKernel)
	var builtinCatalog []connector.ConnectorDefinition
	if options.ConnectorCatalog != nil {
		builtinCatalog, err = options.ConnectorCatalog()
		if err != nil {
			return nil, fmt.Errorf("load Integration connector catalog: %w", err)
		}
	}
	loaded, err := loadedProviders(providers)
	if err != nil {
		return nil, err
	}
	if err := integrationpersistence.SyncConnectorCatalog(ctx, definitions, builtinCatalog, loaded); err != nil {
		return nil, fmt.Errorf("synchronize Integration connector Definitions: %w", err)
	}
	subjectLifecyclePersistence := integrationpersistence.NewSubjectLifecyclePersistence()
	webPush := integrationpersistence.NewWebPushSubscriptionStore(host.Database(), host.Dialect(), subjectLifecyclePersistence)
	if !policy.Offline() {
		resolver = integrationpersistence.NewSecretResolver(host.Database(), host.Dialect(), cipher, subjectLifecyclePersistence)
	}
	delivery, requirements := integrationpersistence.NewExecutionStores(host.Database(), host.Dialect(), providers, resolver, webPush, subjectLifecyclePersistence, definitions, policy)
	operations := integrationpersistence.NewOperationsStore(host.Database(), host.Dialect(), delivery, host.RuntimeTriggers(), definitions, subjectLifecyclePersistence)
	workers := integrationpersistence.NewWorkerStore(host.Database(), host.Dialect(), delivery, operations, application.RuntimeID, subjectLifecyclePersistence)
	if notifying, ok := host.(modulehost.EventWorkNotifierHost); ok {
		workers.SetEventWorkNotifier(notifying.EventWorkNotifier())
	}
	routedWebhooks := integrationpersistence.NewRoutedWebhookStore(host.Database(), host.Dialect(), delivery, subjectLifecyclePersistence)
	domain := integrationservice.New(
		integrationpersistence.NewCatalogStore(definitions),
		requirements,
		delivery,
		webPush,
		operations,
	)
	management := integrationpersistence.NewManagementStore(host.Database(), host.Dialect(), cipher, delivery, subjectLifecyclePersistence)
	management.ConfigureProviderStreamChangeNotifier(workers)
	if options.InstallReleaseCheck != nil {
		if policy != nil {
			options.InstallReleaseCheck(func(context.Context, string, string, string, string, []string) string { return "development_only" })
		} else {
			options.InstallReleaseCheck(management.ReleaseCheck)
		}
	}
	if !policy.Offline() && strings.TrimSpace(options.GoogleQuotaProjectID) != "" {
		quotaObserver, quotaErr := googlequota.New(ctx, googlequota.Config{
			ProjectID: options.GoogleQuotaProjectID, Services: options.GoogleQuotaServices,
			CredentialsFile: options.GoogleQuotaCredentialsFile, BaseURL: options.GoogleQuotaMonitoringBaseURL,
			Timeout: options.GoogleQuotaTimeout,
		})
		if quotaErr != nil {
			return nil, fmt.Errorf("configure Google official quota monitoring: %w", quotaErr)
		}
		management.ConfigureProviderQuotaObserver(quotaObserver)
	}
	applicationService := integrationapplication.New(domain)
	captureAudience := ""
	if policy != nil {
		captureAudience = application.RuntimeID
	}
	binding, err := integrationsdkadapter.NewBinding(mode, captureAudience, applicationService, management, workers)
	if err != nil {
		return nil, err
	}
	if policy.Offline() {
		binding.SetDevelopment(operations)
	}
	binding.SetConnectionAccountReads(integrationapplication.NewAccountReadService(management, domain))
	binding.SetConnectionAccountWrites(integrationapplication.NewAccountWriteService(management, accountwrite.Codec{}, operations, operations))
	binding.SetRoutedWebhooks(routedWebhooks)
	binding.SetSubjectLifecycle(integrationsdkadapter.NewSubjectLifecycleBinding(integrationapplication.NewSubjectLifecycleService(integrationpersistence.NewSubjectLifecycleStore(host.Database(), host.Dialect(), definitions, subjectLifecyclePersistence))))
	workerLanes := 1
	topology := "saas"
	if mode == integrationsdk.DeploymentModeModule {
		workerLanes = 2
		topology = "module"
	}
	providerConfigured := len(loaded) > 0
	monitoringRuntime := monitoringmodel.NewRuntimeState(integrationpersistence.ProviderTaskExecutionConcurrency*workerLanes, providerConfigured, providerConfigured)
	monitoringProvider, err := integrationmonitoring.NewProvider(integrationmonitoring.Sources{Persistence: management, Runtime: monitoringRuntime.Snapshot}, topology)
	if err != nil {
		return nil, err
	}
	binding.SetMonitoring(monitoringProvider, monitoringRuntime)
	if mode == integrationsdk.DeploymentModeModule {
		adapter, err := modulehttp.NewAdapter(binding)
		if err != nil {
			return nil, err
		}
		binding.SetHTTPAdapters([]foundationhttp.Adapter{adapter})
	}
	return binding, nil
}

var _ modulehost.Factory = (*Factory)(nil)

func SchemaMigrations(driver, schema string) ([]modulehost.SchemaMigration, error) {
	return databaseschema.SchemaMigrations(driver, schema)
}

func loadedProviders(registry modulehost.ProviderRegistry) ([]integrationpersistence.LoadedProvider, error) {
	descriptors := registry.Descriptors()
	loaded := make([]integrationpersistence.LoadedProvider, 0, len(descriptors))
	for _, d := range descriptors {
		adapter, ok := registry.Provider(d.ConnectorKey, d.ProviderKey)
		if !ok || adapter == nil {
			return nil, fmt.Errorf("registered Integration descriptor has no adapter for %s/%s", d.ConnectorKey, d.ProviderKey)
		}
		_, supports := adapter.(connector.ConnectionTester)
		item := integrationpersistence.LoadedProvider{ProviderDescriptor: d, SupportsProbe: supports}
		scopes := integrationpersistence.ScopeRequirements{Operations: make(map[string][][]string)}
		if supports {
			probe, _ := connector.ResolveOAuthConnectionTestScopes(adapter)
			scopes.Probe = scopeGroups(probe)
		}
		for _, op := range d.Operations {
			if alternatives, declared := connector.ResolveOAuthOperationScopes(adapter, op.Key); declared && len(alternatives) > 0 {
				scopes.Operations[op.Key] = scopeGroups(alternatives)
			}
		}
		if _, oauth := connector.ResolveOAuthAuthorizer(adapter); oauth || len(scopes.Probe) > 0 || len(scopes.Operations) > 0 {
			item.OAuthScopes = &scopes
		}
		loaded = append(loaded, item)
	}
	return loaded, nil
}

// The SDK returns a deep copy with nil inner slices for empty alternatives.
// On the wire [] means no scopes required. Missing requirements stay unknown.
func scopeGroups(groups [][]string) [][]string {
	for i, group := range groups {
		if group == nil {
			groups[i] = []string{}
		}
	}
	return groups
}
