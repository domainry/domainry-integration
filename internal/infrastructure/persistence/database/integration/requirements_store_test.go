package integration

import (
	"database/sql"
	"encoding/json"
	"testing"

	connector "github.com/domainry/domainry-connector-sdk"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	ormdialect "github.com/domainry/domainry-orm/dialect"
	"github.com/domainry/domainry-orm/query"
	_ "modernc.org/sqlite"
)

func TestRequirementsStorePreservesManagedConnectionState(t *testing.T) {
	database, err := sql.Open("sqlite", "file:integration-requirements?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	rawDialect, _ := ormdialect.New(ormdialect.SQLite)
	dialect := rawDialect.WithSchema("")
	migrations, err := SchemaMigrations("sqlite", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		for _, statement := range migration.Statements {
			if _, err := database.ExecContext(t.Context(), statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	provider := &deliveryTestProvider{descriptor: connector.ProviderDescriptor{ConnectorKey: "crm", ProviderKey: "probe", StartupActivation: connector.StartupActivationDefaultSafe, ConfigFields: []connector.ConfigField{
		{Key: "region", Name: "Region", Type: connector.ConfigFieldText},
		{Key: "timeout", Name: "Timeout", Type: connector.ConfigFieldInteger},
	}, SecretFields: []connector.SecretField{{Key: "token", Name: "Token", CredentialKind: connector.SecretCredentialBearerToken, MaterialFormat: connector.SecretMaterialOpaque, RotationPolicy: connector.SecretRotationManual, ExpiryPolicy: connector.SecretExpiryOptional, TestRequirement: connector.SecretTestOptional}}}}
	store := NewRequirementsStore(database, dialect, deliveryTestProviders{provider: provider}, newTestDefinitionStore())
	requirement := integrationmodel.ConnectionRequirement{Key: "primary", TenantID: "default", ConnectorKey: "crm", ProviderKey: "probe", Name: "Manifest", Config: json.RawMessage(`{"region":"manifest"}`)}
	if err := store.SynchronizeConnections(t.Context(), []integrationmodel.ConnectionRequirement{requirement}); err != nil {
		t.Fatal(err)
	}
	// A restart without a configuration change must not invalidate a probe.
	setVersion := func() {
		if _, err := database.ExecContext(t.Context(), "UPDATE _integration_connections SET updated_at=42 WHERE connection_key='primary'"); err != nil {
			t.Fatal(err)
		}
	}
	checkVersion := func() {
		var version int64
		if err := database.QueryRowContext(t.Context(), "SELECT updated_at FROM _integration_connections WHERE connection_key='primary'").Scan(&version); err != nil || version != 42 {
			t.Fatal("synchronization invalidated unchanged probe", version, err)
		}
	}
	setVersion()
	if err := store.SynchronizeConnections(t.Context(), []integrationmodel.ConnectionRequirement{requirement}); err != nil {
		t.Fatal(err)
	}
	checkVersion()
	update, args, err := query.NewUpdateBuilder(dialect, "_integration_connections").Set("name", "Managed").Set("status", "inactive").Set("config_json", `{"region":"managed","timeout":30}`).Set("secret_refs_json", `{"token":"secret:managed"}`).Set("created_by", "operator").Where(query.Equal("connection_key", "primary")).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.ExecContext(t.Context(), update, args...); err != nil {
		t.Fatal(err)
	}
	if err := store.SynchronizeConnections(t.Context(), []integrationmodel.ConnectionRequirement{requirement}); err != nil {
		t.Fatal(err)
	}
	checkVersion()
	var name, status, configJSON, secretsJSON, createdBy string
	if err := database.QueryRowContext(t.Context(), "SELECT name,status,config_json,secret_refs_json,created_by FROM _integration_connections WHERE connection_key=?", "primary").Scan(&name, &status, &configJSON, &secretsJSON, &createdBy); err != nil {
		t.Fatal(err)
	}
	if name != "Managed" || status != "inactive" || secretsJSON != `{"token":"secret:managed"}` || createdBy != "operator" {
		t.Fatalf("managed state overwritten: name=%q status=%q secrets=%s created_by=%q", name, status, secretsJSON, createdBy)
	}
	var config map[string]any
	if err := json.Unmarshal([]byte(configJSON), &config); err != nil || config["region"] != "managed" || config["timeout"] != float64(30) {
		t.Fatalf("config=%s err=%v", configJSON, err)
	}

	for _, column := range []string{"connector_key", "provider_key"} {
		stmt, args, err := query.NewUpdateBuilder(dialect, "_integration_connections").Set(column, "other").Where(query.Equal("connection_key", "primary")).Build()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.ExecContext(t.Context(), stmt, args...); err != nil {
			t.Fatal(err)
		}
		if err := store.SynchronizeConnections(t.Context(), []integrationmodel.ConnectionRequirement{requirement}); err == nil {
			t.Fatal("accepted identity conflict", column)
		}
		checkVersion()
		if _, err := database.ExecContext(t.Context(), "UPDATE _integration_connections SET connector_key='crm',provider_key='probe' WHERE connection_key='primary'"); err != nil {
			t.Fatal(err)
		}
	}
}
