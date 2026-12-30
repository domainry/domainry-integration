package saas

import (
	"database/sql"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/domainry/domainry-connectors/catalog"
	smtp "github.com/domainry/domainry-connectors/providers/email/smtp"
	sdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration-sdk/remote"
	module "github.com/domainry/domainry-integration/internal/assembly/module"
	ormdialect "github.com/domainry/domainry-orm/dialect"
)

func TestRemoteCaptureRestartAndIsolation(t *testing.T) {
	ctx := t.Context()
	db, err := sql.Open("sqlite", t.TempDir()+"/capture.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	dialect, _ := ormdialect.New(ormdialect.SQLite)
	host := accountSaaSHost{newTestHost(db, dialect.WithSchema(""))}
	app := sdk.ApplicationRef{RuntimeID: "capture-test"}
	opts := Options{ConnectorCatalog: catalog.Definitions, DevelopmentCapture: &module.DevelopmentCapture{
		Environment: "development", RuntimeID: app.RuntimeID, TenantID: "tenant-a", Targets: map[string]string{"mail": "email/smtp"}, SMTP: smtp.New,
	}}
	var first string
	for attempt := range 2 {
		if attempt == 1 {
			result, err := db.ExecContext(ctx, "UPDATE _integration_invocations SET capture_expires_at=1 WHERE invocation_id=? AND capture_expires_at>1", first)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := result.RowsAffected(); n != 1 || err != nil {
				t.Fatal("missing persisted capture deadline", n, err)
			}
		}
		func() {
			service, err := Open(ctx, app, host, "fixture-token", opts)
			if err != nil {
				t.Fatal(err)
			}
			defer service.Close(ctx)
			if attempt == 1 {
				var meta string
				if err := db.QueryRowContext(ctx, "SELECT metadata_json FROM _integration_invocations WHERE invocation_id=? AND capture_expires_at=0", first).Scan(&meta); err != nil || meta != `{"kind":"development-capture-v1","expired":true}` {
					t.Fatal("startup did not expire summary", meta, err)
				}
			}
			server := httptest.NewServer(service.Handler)
			defer server.Close()
			b, err := NewFactory(remote.NewFactory(remote.Options{BaseURL: server.URL, Token: "fixture-token", HTTPClient: server.Client()})).OpenSaaS(ctx, app, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close(ctx)
			if !slices.Contains(b.Descriptor().Capabilities, "delivery.development_capture") {
				t.Fatal("missing delivery boundary")
			}
			if _, err := remote.NewFactory(remote.Options{BaseURL: server.URL, Token: "fixture-token", HTTPClient: server.Client()}).OpenSaaS(ctx, sdk.ApplicationRef{RuntimeID: "other"}, nil); err == nil {
				t.Fatal("foreign runtime accepted")
			}
			if err = b.Requirements().SynchronizeConnections(ctx, []sdk.ConnectionRequirement{{TenantID: "tenant-a", Key: "mail", ConnectorKey: "email", ProviderKey: "smtp", Config: []byte("{}")}}); err != nil {
				t.Fatal(err)
			}
			m := b.(sdk.ManagementBinding).Management()
			probe, err := m.TestConnection(ctx, "tenant-a", "mail", sdk.ConnectionTestRequest{Operation: "test_connection", Confirm: true})
			if err != nil || probe.Receipt.ResultRef != "capture:probe" || probe.Connection.Config != nil || probe.Connection.SecretRefs != nil {
				t.Fatalf("remote probe %+v %v", probe, err)
			}
			if _, err = m.TestConnection(ctx, "tenant-b", "mail", sdk.ConnectionTestRequest{Operation: "test_connection", Confirm: true}); err == nil {
				t.Fatal("cross tenant probe")
			}
			if _, err = m.UpsertConnection(ctx, "tenant-a", "unavailable", "actor", sdk.ConnectionInput{ConnectorKey: "payment", ProviderKey: "stripe"}); err == nil {
				t.Fatal("catalog entry became runnable")
			}
			receipt, err := b.Delivery().Accept(ctx, sdk.DeliveryRequest{MessageID: "pending", DeduplicationKey: "once", TenantID: "tenant-a", ConnectionKey: "mail", ConnectorKey: "email", Operation: "send_email", Payload: []byte(`{"to":["test@example.invalid"],"subject":"preview","text":"preview"}`)})
			if err != nil || receipt.ResultRef != "capture:accepted" || receipt.InvocationID == "" || first != "" && first != receipt.InvocationID {
				t.Fatalf("remote receipt %+v %v", receipt, err)
			}
			first = receipt.InvocationID
		}()
	}
	var count int
	if err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM _integration_invocations WHERE operation='send_email'").Scan(&count); err != nil || count != 1 {
		t.Fatalf("count=%d %v", count, err)
	}
	if service, err := Open(ctx, app, host, "fixture-token", Options{}); err == nil {
		service.Close(ctx)
		t.Fatal("capture database opened in standard mode")
	}
}
