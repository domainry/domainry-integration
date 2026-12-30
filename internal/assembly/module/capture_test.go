package moduleassembly

import (
	"encoding/json"
	"strings"
	"testing"

	smtp "github.com/domainry/domainry-connectors/providers/email/smtp"
	webhook "github.com/domainry/domainry-connectors/providers/webhook/http"
	sdk "github.com/domainry/domainry-integration-sdk"
)

func developmentOptions() Options {
	return Options{DevelopmentCapture: &DevelopmentCapture{
		Environment: "development", RuntimeID: "runtime-a", TenantID: "tenant-a",
		Targets: map[string]string{"mail": "email/smtp", "out": "webhook/http"},
		SMTP:    smtp.New, Webhook: webhook.New,
	}}
}

func TestDevelopmentCapture(t *testing.T) {
	for _, mode := range []sdk.DeploymentMode{sdk.DeploymentModeModule, sdk.DeploymentModeSaaS} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := t.Context()
			host := openTestHost(t)
			app := sdk.ApplicationRef{RuntimeID: "runtime-a"}
			opts := developmentOptions()
			b, err := OpenHosted(ctx, app, host, mode, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close(ctx)
			requirements := []sdk.ConnectionRequirement{
				{Key: "mail", TenantID: "tenant-a", ConnectorKey: "email", ProviderKey: "smtp", Config: json.RawMessage("{}")},
				{Key: "out", TenantID: "tenant-a", ConnectorKey: "webhook", ProviderKey: "http", Config: json.RawMessage("{}")},
			}
			for range 2 {
				if err := b.Requirements().SynchronizeConnections(ctx, requirements); err != nil {
					t.Fatal(err)
				}
			}
			management := b.(sdk.ManagementBinding).Management()
			conns, err := management.ListConnections(ctx, "tenant-a")
			if err != nil || len(conns) != 2 {
				t.Fatalf("connections=%v %v", conns, err)
			}
			for _, c := range conns {
				if c.Status != "active" || len(c.SecretRefs) != 0 {
					t.Fatalf("bad capture connection %+v", c)
				}
			}
			for _, c := range conns {
				result, err := management.TestConnection(ctx, "tenant-a", c.Key, sdk.ConnectionTestRequest{Operation: "test_connection", Confirm: true})
				if err != nil || result.Receipt.ResultRef != "capture:probe" || result.Receipt.Status != "succeeded" {
					t.Fatalf("management probe %+v %v", result, err)
				}
			}
			if _, err := management.UpsertConnection(ctx, "tenant-a", "noprobes", "actor", sdk.ConnectionInput{ConnectorKey: "crm", ProviderKey: "probe"}); err != nil {
				t.Fatal(err)
			}
			unavailable, err := management.TestConnection(ctx, "tenant-a", "noprobes", sdk.ConnectionTestRequest{Operation: "test_connection"})
			if err != nil || unavailable.Receipt.ErrorCode != "probe_unsupported" || unavailable.Receipt.Status != "failed" {
				t.Fatalf("unsupported probe: %+v %v", unavailable, err)
			}
			if err := management.DeleteConnection(ctx, "tenant-a", "mail"); err == nil {
				t.Fatal("capture connection deleted")
			}
			for _, change := range []func(*sdk.ConnectionRequirement){
				func(r *sdk.ConnectionRequirement) { r.TenantID = "tenant-b" },
				func(r *sdk.ConnectionRequirement) { r.Key = "undeclared" },
				func(r *sdk.ConnectionRequirement) { r.Config = []byte(`{"host":"mail.real.example"}`) },
			} {
				r := requirements[0]
				change(&r)
				if err := b.Requirements().SynchronizeConnections(ctx, []sdk.ConnectionRequirement{r}); err == nil {
					t.Fatal("accepted target override")
				}
			}
			operations := b.(sdk.OperationsBinding).Operations()
			for _, x := range []struct{ key, kind, action, payload string }{
				{"out", "webhook", "send", `{"note":"sensitive-test"}`},
				{"mail", "email", "send_email", `{"to":["private@example.invalid"],"subject":"test","text":"sensitive-test"}`},
				{"mail", "email", "send_file_email", `{"to":["private@example.invalid"],"subject":"test","_runtime_attachment_base64":"c2Vuc2l0aXZlLXRlc3Q=","_runtime_attachment_filename":"sensitive-test.txt","_runtime_attachment_content_type":"text/plain"}`},
			} {
				r := sdk.DeliveryRequest{MessageID: "id-" + x.action, DeduplicationKey: "once", TenantID: "tenant-a", ConnectorKey: x.kind, ConnectionKey: x.key, Operation: x.action, Payload: []byte(x.payload)}
				receipt, err := b.Delivery().Accept(ctx, r)
				if err != nil || receipt.ResultRef != "capture:accepted" {
					t.Fatalf("%s %+v %v", x.action, receipt, err)
				}
				if _, err := b.Delivery().Query(ctx, r.MessageID); err == nil {
					t.Fatal("bare receipt query accepted")
				}
				again, err := b.Delivery().Accept(ctx, r)
				if err != nil || again != receipt {
					t.Fatalf("replay=%+v %v", again, err)
				}
				inv, err := operations.GetInvocation(ctx, "tenant-a", receipt.InvocationID)
				if err != nil || inv.Metadata["observed"] != true || inv.Metadata["attachment"] != (x.action == "send_file_email") {
					t.Fatalf("%+v %v", inv, err)
				}
				for _, bad := range []string{"", "undeclared"} {
					r.ConnectionKey = bad
					if _, err := b.Delivery().Accept(ctx, r); err == nil {
						t.Fatal("invalid replay scope accepted")
					}
				}
				r.ConnectionKey = x.key
				r.TenantID = "tenant-b"
				if _, err := b.Delivery().Accept(ctx, r); err == nil {
					t.Fatal("cross tenant replay")
				}
			}
			res, err := host.database.ExecContext(ctx, "UPDATE _integration_invocations SET capture_expires_at=1 WHERE operation='send_email' AND capture_expires_at>1")
			if err != nil {
				t.Fatal(err)
			}
			if n, err := res.RowsAffected(); err != nil || n != 1 {
				t.Fatal("missing capture expiry", err)
			}
			r := sdk.ProviderCallRequest{RequestID: "test-security", TenantID: "tenant-a", ConnectorKey: "email", ConnectionKey: "mail", Operation: "send_security_email", Payload: []byte(`{"to":["private@example.invalid"],"subject":"test","text":"sensitive-test"}`), PersistenceMode: sdk.ProviderCallPersistenceSensitive, MaskedDestination: "masked"}
			result, err := operations.Call(ctx, r)
			if err != nil || result.Invocation.ResponseRef != "capture:accepted" {
				t.Fatalf("security=%+v %v", result, err)
			}
			r.RequestID = "real-address"
			r.Payload = []byte(`{"to":["private@example.com"],"subject":"test","text":"sensitive-test"}`)
			if _, err := operations.Call(ctx, r); err == nil {
				t.Fatal("real security email accepted")
			}
			r.RequestID = "probe"
			r.Operation = "test_connection"
			r.Payload = []byte("{}")
			r.PersistenceMode = ""
			r.MaskedDestination = ""
			probe, err := operations.Call(ctx, r)
			if err != nil || probe.Invocation.ResponseRef != "capture:probe" {
				t.Fatalf("probe=%+v %v", probe, err)
			}
			var expired, fresh int
			if err := host.database.QueryRowContext(ctx, `SELECT COUNT(*) FROM _integration_invocations WHERE metadata_json='{"kind":"development-capture-v1","expired":true}' AND operation='send_email' AND capture_expires_at=0`).Scan(&expired); err != nil || expired != 1 {
				t.Fatal("expired summary retained", expired, err)
			}
			if err := host.database.QueryRowContext(ctx, `SELECT COUNT(*) FROM _integration_invocations WHERE capture_expires_at>1 AND status='succeeded' AND operation IN ('send','send_file_email','send_security_email')`).Scan(&fresh); err != nil || fresh != 3 {
				t.Fatal("fresh summaries lost", fresh, err)
			}
			var rejected int
			if err := host.database.QueryRowContext(ctx, `SELECT COUNT(*) FROM _integration_invocations WHERE capture_expires_at>1 AND status='failed' AND operation='send_security_email'`).Scan(&rejected); err != nil || rejected != 1 {
				t.Fatal("failed capture missing expiry", rejected, err)
			}
			rows, err := host.database.QueryContext(ctx, "SELECT metadata_json, response_ref, error FROM _integration_invocations WHERE connection_key IN ('mail','out')")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			count := 0
			for rows.Next() {
				var meta string
				var ref, detail *string
				if err := rows.Scan(&meta, &ref, &detail); err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(meta, "development-capture-v1") {
					t.Fatalf("missing capture metadata %s", meta)
				}
				for _, field := range []*string{&meta, ref, detail} {
					if field != nil && strings.ContainsAny(*field, "@") {
						t.Fatal("address in evidence")
					}
					if field != nil && (strings.Contains(*field, "sensitive-test") || strings.Contains(*field, "c2Vu")) {
						t.Fatal("payload in evidence")
					}
				}
				count++
			}
			if rows.Err() != nil || count != 8 {
				t.Fatalf("count=%d err=%v", count, rows.Err())
			}
		})
	}
}

func TestCaptureEnvironmentRequiresExplicitHostConstructors(t *testing.T) {
	t.Setenv("INTEGRATION_ENVIRONMENT", "development")
	t.Setenv("INTEGRATION_CAPTURE_RUNTIME_ID", "runtime-a")
	t.Setenv("INTEGRATION_CAPTURE_TENANT_ID", "tenant-a")
	t.Setenv("INTEGRATION_CAPTURE_SMTP_KEY", "")
	t.Setenv("INTEGRATION_CAPTURE_WEBHOOK_KEY", "")
	app := sdk.ApplicationRef{RuntimeID: "runtime-a"}
	host := openTestHost(t)
	if _, err := NewFactory(OptionsFromEnvironment()).OpenModule(t.Context(), app, host); err == nil {
		t.Fatal("incomplete environment enabled standard delivery")
	}
	t.Setenv("INTEGRATION_CAPTURE_SMTP_KEY", "mail")
	options := OptionsFromEnvironment()
	if _, err := NewFactory(options).OpenModule(t.Context(), app, host); err == nil {
		t.Fatal("missing constructor enabled standard delivery")
	}
	factory := NewFactory(options)
	if _, err := factory.WithDevelopmentCapture(nil, webhook.New); err == nil {
		t.Fatal("missing selected constructor")
	}
	bound, err := factory.WithDevelopmentCapture(smtp.New, webhook.New)
	if err != nil {
		t.Fatal(err)
	}
	if bound.options.DevelopmentCapture.Webhook != nil || factory.options.DevelopmentCapture.SMTP != nil {
		t.Fatal("bound unused constructor or mutated factory")
	}
	for _, bad := range []captureHostFixture{{host, "production", "tenant-a"}, {host, "development", "tenant-b"}, {host, "", "tenant-a"}} {
		if _, err := bound.OpenModule(t.Context(), app, bad); err == nil {
			t.Fatal("invalid host scope")
		}
	}
	if len(host.registrar.owners) != 0 {
		t.Fatal("invalid scope touched database")
	}
	binding, err := bound.OpenModule(t.Context(), app, host)
	if err != nil {
		t.Fatal(err)
	}
	defer binding.Close(t.Context())
}

func (*testHost) DevelopmentCaptureScope() (string, string) { return "development", "tenant-a" }

type captureHostFixture struct {
	*testHost
	environment, tenant string
}

func (h captureHostFixture) DevelopmentCaptureScope() (string, string) {
	return h.environment, h.tenant
}
