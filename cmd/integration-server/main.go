package main

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	connectorscatalog "github.com/domainry/domainry-connectors/catalog"
	connectormodule "github.com/domainry/domainry-connectors/module"
	shareddefinition "github.com/domainry/domainry-foundation/definition"
	"github.com/domainry/domainry-foundation/logging"
	"github.com/domainry/domainry-foundation/processhost"
	"github.com/domainry/domainry-foundation/telemetry"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
	saasassembly "github.com/domainry/domainry-integration/internal/assembly/saas"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport"
	integrationmigration "github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/migration"
	"github.com/domainry/domainry-integration/internal/infrastructure/security"
	monitoringsdk "github.com/domainry/domainry-monitoring-sdk"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	monitoringmodulehost "github.com/domainry/domainry-monitoring-sdk/modulehost"
	monitoringopenmetrics "github.com/domainry/domainry-monitoring-sdk/openmetrics"
	monitoringtargethttp "github.com/domainry/domainry-monitoring-sdk/targethttp"
	ormdialect "github.com/domainry/domainry-orm/dialect"
	_ "modernc.org/sqlite"
)

func main() {
	if run() != nil {
		os.Exit(1)
	}
}

func run() (runErr error) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	observability, err := processhost.Open(ctx, processhost.Config{ServiceName: "domainry-integration"})
	if err != nil {
		return err
	}
	started := false
	startupFailure := logging.Failure{Stage: "configuration_validate"}
	defer func() {
		if !started && runErr != nil {
			observability.StartFailed(context.Background(), runErr, startupFailure)
			runErr = errors.Join(runErr, observability.Close(context.Background(), nil))
			return
		}
		runErr = observability.Finish(context.Background(), nil, runErr)
	}()
	application := integrationsdk.ApplicationRef{RuntimeID: strings.TrimSpace(os.Getenv("INTEGRATION_RUNTIME_ID"))}
	token := strings.TrimSpace(os.Getenv("INTEGRATION_SERVICE_TOKEN"))
	if err := application.Validate(); err != nil {
		return err
	}
	if token == "" {
		return errors.New("INTEGRATION_SERVICE_TOKEN is required")
	}
	capture, err := configuredCapture(application.RuntimeID, os.Getenv)
	if err != nil {
		return err
	}
	var cipher modulehost.SecretMaterialCipher
	var registry modulehost.ProviderRegistry
	if capture == nil || !capture.Offline {
		cipher, err = configuredCipher(os.Getenv("INTEGRATION_MASTER_KEY"))
		if err != nil {
			return err
		}
		providers, err := configuredProviders(strings.TrimSpace(os.Getenv("INTEGRATION_WEB_PROXY_ORIGIN")))
		if err != nil {
			return err
		}
		registry, err = connectormodule.NewFactory(connectormodule.Options{Providers: providers}).Registry()
		if err != nil {
			return err
		}
	}
	path := strings.TrimSpace(os.Getenv("INTEGRATION_SQLITE_PATH"))
	if path == "" {
		path = "integration.db"
	}
	startupFailure = logging.Failure{Stage: "database_initialize", Dependency: "integration_database"}
	database, err := telemetry.OpenObservedSQL("sqlite", path, "runtime", nil)
	if err != nil {
		return fmt.Errorf("open Integration database: %w", err)
	}
	defer database.Close()
	database.SetMaxOpenConns(1)
	dialect, _ := ormdialect.New(ormdialect.SQLite)
	host := &standaloneHost{database: database, dialect: dialect.WithSchema(""), providers: registry, cipher: cipher}
	startupFailure = logging.Failure{Stage: "module_assembly"}
	service, err := saasassembly.Open(ctx, application, host, token, saasassembly.Options{ConnectorCatalog: connectorscatalog.Definitions, DevelopmentCapture: capture})
	if err != nil {
		return err
	}
	defer service.Close(context.Background())
	providerBinding, ok := service.Binding.(interface {
		MonitoringProvider() monitoringmodulehost.Provider
	})
	if !ok || providerBinding.MonitoringProvider() == nil {
		return errors.New("Integration monitoring provider is unavailable")
	}
	monitoringProvider := providerBinding.MonitoringProvider()
	monitoringHost := standaloneMonitoringHost{
		identity: monitoringcontract.Identity{ServiceName: "domainry-integration", ServiceVersion: strings.TrimSpace(os.Getenv("DOMAINRY_SERVICE_VERSION"))},
		provider: monitoringProvider,
	}
	if monitoringHost.identity.ServiceVersion == "" {
		monitoringHost.identity.ServiceVersion = "dev"
	}
	if err = observability.RegisterMetricsProvider(processhost.MetricsProviderFunc(func(metricsCtx context.Context, writer io.Writer) error {
		return monitoringopenmetrics.WriteHost(metricsCtx, writer, application.RuntimeID, monitoringHost)
	})); err != nil {
		return err
	}
	operationsToken := strings.TrimSpace(os.Getenv("INTEGRATION_OPERATIONS_ACCESS_TOKEN"))
	if operationsToken == "" {
		return errors.New("INTEGRATION_OPERATIONS_ACCESS_TOKEN is required")
	}
	monitoringTarget, err := monitoringtargethttp.New(monitoringtargethttp.Config{Application: monitoringsdk.ApplicationRef{RuntimeID: application.RuntimeID}, Host: monitoringHost, Token: operationsToken})
	if err != nil {
		return err
	}
	switch persistence := strings.TrimSpace(os.Getenv("INTEGRATION_SUBJECT_LIFECYCLE_PERSISTENCE")); persistence {
	case "":
		// Subject lifecycle endpoints remain fail-closed until a deployment that
		// shares Lifecycle's schema opts in explicitly.
	case "shared":
		if err := service.BindSubjectLifecyclePersistence(context.Background()); err != nil {
			return fmt.Errorf("bind shared Subject Lifecycle persistence: %w", err)
		}
	default:
		return fmt.Errorf("INTEGRATION_SUBJECT_LIFECYCLE_PERSISTENCE must be empty or shared")
	}
	address := strings.TrimSpace(os.Getenv("INTEGRATION_HTTP_ADDRESS"))
	if address == "" {
		address = ":8080"
	}
	server := &http.Server{Addr: address, Handler: integrationHTTPHandler(service.Handler, monitoringTarget.Routes(), observability), ReadHeaderTimeout: 5 * time.Second}
	startupFailure = logging.Failure{Stage: "listener_bind", Dependency: "public_listener"}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	workerDone := service.StartWorkers(ctx, time.Second, 25)
	defer func() {
		cancel()
		<-workerDone
	}()
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	started = true
	observability.Started(ctx, map[string]any{"listener_group": "public"})
	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		observability.Stopping(context.Background(), map[string]any{"reason": "signal"})
		shutdownCtx, release := context.WithTimeout(context.Background(), 10*time.Second)
		defer release()
		return server.Shutdown(shutdownCtx)
	}
}

type standaloneMonitoringHost struct {
	identity monitoringcontract.Identity
	provider monitoringmodulehost.Provider
}

func (host standaloneMonitoringHost) Identity() monitoringcontract.Identity { return host.identity }
func (host standaloneMonitoringHost) Providers() []monitoringmodulehost.Provider {
	return []monitoringmodulehost.Provider{host.provider}
}

func integrationHTTPHandler(public, operations http.Handler, observability *processhost.Host) http.Handler {
	if public == nil {
		public = http.NotFoundHandler()
	}
	if operations == nil {
		operations = http.NotFoundHandler()
	}
	if observability != nil {
		public = observability.Handler("public", public)
		operations = observability.Handler("ops", operations)
	}
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/metrics", monitoringsdk.InternalDescriptorPath, monitoringsdk.InternalSnapshotPath:
			operations.ServeHTTP(response, request)
		default:
			public.ServeHTTP(response, request)
		}
	})
}

type standaloneHost struct {
	database    *sql.DB
	dialect     ormdialect.Renderer
	migrationMu sync.Mutex
	providers   modulehost.ProviderRegistry
	cipher      modulehost.SecretMaterialCipher
}

func (h *standaloneHost) Database() modulehost.Database                 { return h.database }
func (h *standaloneHost) Dialect() modulehost.Dialect                   { return h.dialect }
func (h *standaloneHost) Migrations() modulehost.MigrationRegistrar     { return h }
func (h *standaloneHost) Providers() modulehost.ProviderRegistry        { return h.providers }
func (h *standaloneHost) SecretCipher() modulehost.SecretMaterialCipher { return h.cipher }
func (*standaloneHost) RuntimeTriggers() integrationsdk.TriggerSink     { return unavailableTrigger{} }
func (*standaloneHost) Driver() string                                  { return "sqlite" }
func (*standaloneHost) Schema() string                                  { return "" }
func (h *standaloneHost) ApplyOwnedMigrations(ctx context.Context, owner string, migrations []modulehost.SchemaMigration) error {
	if owner != "integration" && owner != shareddefinition.MigrationOwner {
		return fmt.Errorf("unsupported migration owner %q", owner)
	}
	h.migrationMu.Lock()
	defer h.migrationMu.Unlock()
	return integrationmigration.ApplyOwnedMigrations(ctx, h.database, h.dialect, owner, migrations)
}

type unavailableTrigger struct{}

func (unavailableTrigger) Trigger(context.Context, integrationsdk.TriggerRequest) (integrationsdk.RuntimeExecutionReceipt, error) {
	return integrationsdk.RuntimeExecutionReceipt{}, errors.New("standalone Integration Runtime TriggerSink is not configured")
}

func configuredCipher(encoded string) (*security.SecretCipher, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(encoded))
	if err != nil || len(key) != 32 {
		return nil, errors.New("INTEGRATION_MASTER_KEY is required: base64-encoded 32-byte AES key")
	}
	return security.NewSecretCipher(key)
}

// Provider families receive separate, host-owned network policies. Registering
// a web connection cannot expand the Google/Microsoft transport allowlist.
func configuredProviders(webOrigin string) (connector.ProviderSet, error) {
	providers, err := connectormodule.WorkAccountProviders(connectortransport.NewWorkAccounts())
	if err != nil || webOrigin == "" {
		return providers, err
	}
	transport, err := connectortransport.NewPublicWeb(webOrigin)
	if err != nil {
		return connector.ProviderSet{}, err
	}
	webProviders, err := connectormodule.PublicWebProviders(transport)
	if err != nil {
		return connector.ProviderSet{}, err
	}
	providers.Providers = append(providers.Providers, webProviders.Providers...)
	return providers, nil
}
