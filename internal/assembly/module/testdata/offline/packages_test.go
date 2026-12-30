package moduleassembly

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/domainry/domainry-connectors/providers/payment/stripe"
	"github.com/domainry/domainry-integration-sdk/modulehost"
	adapter "github.com/domainry/domainry-integration/internal/adapter/integrationsdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/persistence/database/migration"
	"strings"
	"testing"

	dev "github.com/domainry/domainry-connectors/development"
	"github.com/domainry/domainry-connectors/providers/collaboration/slack"
	"github.com/domainry/domainry-connectors/providers/file_storage/s3"
	sf "github.com/domainry/domainry-connectors/providers/logistics/sf_express"
	tools "github.com/domainry/domainry-connectors/providers/saas_tool/composio"
	sdk "github.com/domainry/domainry-integration-sdk"
)

func TestOfflinePackages(t *testing.T) {
	for _, mode := range []sdk.DeploymentMode{sdk.DeploymentModeModule, sdk.DeploymentModeSaaS} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := t.Context()
			host := ledgerHost{openTestHost(t)}
			app := sdk.ApplicationRef{RuntimeID: "runtime-a"}
			opts := Options{DevelopmentCapture: &DevelopmentCapture{Environment: "development", RuntimeID: "runtime-a", TenantID: "tenant-a", Offline: true,
				Targets:      map[string]string{"checkout": "payment/stripe", "notify": "collaboration/slack", "docs": "file_storage/s3", "other": "file_storage/s3", "ship": "logistics/sf_express", "tools": "saas_tool/composio"},
				Constructors: map[string]dev.Constructor{"payment/stripe": dev.Bind(stripe.New), "collaboration/slack": dev.Bind(slack.New), "file_storage/s3": dev.Bind(s3.New), "logistics/sf_express": dev.Bind(sf.New), "saas_tool/composio": dev.Bind(tools.New)}}}
			b, err := OpenHosted(ctx, app, host, mode, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { b.Close(ctx) }()
			for key, pair := range opts.DevelopmentCapture.Targets {
				kind, provider, _ := strings.Cut(pair, "/")
				req := sdk.ConnectionRequirement{Key: key, TenantID: "tenant-a", ConnectorKey: kind, ProviderKey: provider, Config: json.RawMessage("{}")}
				if err := b.Requirements().SynchronizeConnections(ctx, []sdk.ConnectionRequirement{req}); err != nil {
					t.Fatal(err)
				}
				test, err := b.(sdk.ManagementBinding).Management().TestConnection(ctx, "tenant-a", key, sdk.ConnectionTestRequest{Operation: "test_connection"})
				if err != nil || test.Receipt.ResultRef != "capture:probe" {
					t.Fatal(test.Receipt, err)
				}
			}
			ops := b.(sdk.OperationsBinding).Operations()
			ctl := b.(*adapter.Binding).Development()
			if _, err := ctl.ManageScenario(ctx, "tenant-a", "checkout", "", []byte(`{"action":"inspect"}`)); err == nil {
				t.Fatal("unauthorized control")
			}
			control := func(permission, id, command string) string {
				t.Helper()
				auth := model.WithAccessScope(ctx, model.AccessScope{TenantID: "tenant-a", PermissionKey: permission, ActorID: "admin", Unrestricted: true})
				result, err := ctl.ManageScenario(auth, "tenant-a", "checkout", id, json.RawMessage(command))
				if err != nil {
					t.Fatal(command, err)
				}
				return string(result)
			}
			intent, err := ops.Call(ctx, sdk.ProviderCallRequest{TenantID: "tenant-a", ConnectorKey: "payment", ConnectionKey: "checkout", Operation: "create_payment_intent", RequestID: "O-108", Payload: []byte(`{"amount":12900,"currency":"CNY"}`)})
			if err != nil {
				t.Fatal(err)
			}
			var pi struct{ ID string }
			if err := json.Unmarshal(intent.Response, &pi); err != nil || pi.ID == "" {
				t.Fatal("no intent", err)
			}
			for range 2 {
				control(sdk.ActionIntegrationDevelopmentUpsert, "cmd", fmt.Sprintf(`{"action":"succeed","id":%q}`, pi.ID))
			}
			snapshot := control(sdk.ActionIntegrationDevelopmentGet, "", `{"action":"inspect"}`)
			var st struct{ Events []struct{ ID, Type string } }
			if err := json.Unmarshal([]byte(snapshot), &st); err != nil || len(st.Events) != 1 || st.Events[0].Type != "payment_intent.succeeded" {
				t.Fatal(snapshot, err)
			}
			event := fmt.Sprintf(`{"action":"dispatch","id":%q}`, st.Events[0].ID)
			first := control(sdk.ActionIntegrationDevelopmentReplay, "", event)
			if again := control(sdk.ActionIntegrationDevelopmentReplay, "", event); first != again || !strings.Contains(first, "event_id") {
				t.Fatal("event replay changed", first, again)
			}
			send := sdk.DeliveryRequest{MessageID: "order-1", DeduplicationKey: "once", TenantID: "tenant-a", ConnectorKey: "collaboration", ConnectionKey: "notify", Operation: "send_message", Payload: []byte(`{"recipient":"orders","text":"order-125"}`)}
			manager := model.WithAccessScope(ctx, model.AccessScope{TenantID: "tenant-a", PermissionKey: sdk.ActionIntegrationDevelopmentUpsert, ActorID: "admin", Unrestricted: true})
			if _, e := ctl.ManageScenario(manager, "tenant-a", "notify", "disable", []byte(`{"action":"fault","id":"unavailable"}`)); e != nil {
				t.Fatal(e)
			}
			if _, e := b.Delivery().Accept(ctx, send); e == nil || !strings.Contains(e.Error(), "development.unavailable") {
				t.Fatal("expected transient failure", e)
			}
			inspector := model.WithAccessScope(ctx, model.AccessScope{TenantID: "tenant-a", PermissionKey: sdk.ActionIntegrationDevelopmentGet, ActorID: "admin", Unrestricted: true})
			if _, e := b.Delivery().Query(ctx, send.MessageID); e == nil {
				t.Fatal("missing scope accepted")
			}
			if failed, e := b.Delivery().Query(inspector, send.MessageID); e != nil || failed.Status != "failed" {
				t.Fatal("fault ignored", e, failed)
			}
			if _, e := ctl.ManageScenario(manager, "tenant-a", "notify", "recover", []byte(`{"action":"fault","id":""}`)); e != nil {
				t.Fatal(e)
			}
			receipt, err := b.Delivery().Accept(ctx, send)
			if err != nil || receipt.ResultRef != "capture:accepted" {
				t.Fatal(receipt, err)
			}
			if again, err := b.Delivery().Accept(ctx, send); err != nil || again != receipt {
				t.Fatal(again, err)
			}

			data, e := ctl.ManageScenario(inspector, "tenant-a", "notify", "", []byte(`{"action":"inspect"}`))
			var preview struct{ Inbox []json.RawMessage }
			if e != nil || json.Unmarshal(data, &preview) != nil || len(preview.Inbox) != 1 {
				t.Fatal("expected one delivery after retry", e)
			}
			send.Payload = []byte(`{"recipient":"orders","text":"different"}`)
			if _, err := b.Delivery().Accept(ctx, send); err == nil {
				t.Fatal("accepted conflicting replay")
			}
			call := sdk.ProviderCallRequest{RequestID: "write", TenantID: "tenant-a", ConnectorKey: "file_storage", ConnectionKey: "docs", Operation: "put_text", Payload: []byte(`{"path":"test.txt","content":"order-125"}`)}
			put, err := ops.Call(ctx, call)
			if err != nil || !strings.Contains(string(put.Response), `"bytes":9`) {
				t.Fatal(err, string(put.Response))
			}
			if again, err := ops.Call(ctx, call); err != nil || string(again.Response) != string(put.Response) {
				t.Fatal("replay", err, string(again.Response))
			}
			call.Payload = []byte(`{"path":"test.txt","content":"changed"}`)
			if _, err := ops.Call(ctx, call); err == nil {
				t.Fatal("accepted conflicting write")
			}
			call.RequestID = "read"
			call.Payload = []byte(`{"path":"test.txt"}`)
			call.Operation = "get_text"
			get, err := ops.Call(ctx, call)
			if err != nil || !strings.Contains(string(get.Response), "order-125") {
				t.Fatal(err, string(get.Response))
			}
			if data, _ := json.Marshal(get.Invocation.Metadata); strings.Contains(string(data), "order-125") {
				t.Fatal("response in public history")
			}
			for _, key := range []string{"other", "not-bound"} {
				call.ConnectionKey = key
				call.RequestID = "read-" + key
				if _, err := ops.Call(ctx, call); err == nil {
					t.Fatal("cross-connection access", key)
				}
			}
			auth := model.WithAccessScope(ctx, model.AccessScope{TenantID: "tenant-a", PermissionKey: sdk.ActionIntegrationDevelopmentUpsert, ActorID: "admin", Unrestricted: true})
			_, err = ctl.ManageScenario(auth, "tenant-a", "tools", "tool-fixture", []byte(`{"action":"sample","sample":{"operation":"start_tool","contract_sha256":"cb26e85b978c2c5c8808761c9a7d625e1afe84cf5a79a897eb74fa5d42e90651","input":{"tool":"demo"},"output":{"id":"task_1"}}}`))
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range [][4]string{
				{"checkout", "payment", "process_card_payment", `{"amount":120,"currency":"usd","payment_method":"pm_dev_approved"}`},
				{"ship", "logistics", "create_shipment_operation", `{"input":{"orderId":"ord"}}`},
				{"tools", "saas_tool", "start_tool", `{"tool":"demo"}`},
			} {
				req := sdk.DeliveryRequest{MessageID: "start-" + row[0], DeduplicationKey: "start-" + row[0], TenantID: "tenant-a", ConnectorKey: row[1], ConnectionKey: row[0], Operation: row[2], Payload: []byte(row[3])}
				first, err := b.Delivery().Accept(ctx, req)
				if err != nil || first.ResultRef != "capture:accepted" {
					t.Fatal(row[2], err, first)
				}
				if again, err := b.Delivery().Accept(ctx, req); err != nil || again != first {
					t.Fatal("start replay", row[2], err)
				}
			}
			send.Payload = []byte(`{"recipient":"orders","text":"order-125"}`)
			b.Close(ctx)
			reopened, err := OpenHosted(ctx, app, host, mode, opts)
			if err != nil {
				t.Fatal(err)
			}
			b = reopened
			if again, e := b.Delivery().Accept(ctx, send); e != nil || again != receipt {
				t.Fatal("restart replay", again, e)
			}
			call.RequestID = "restart"
			call.ConnectionKey = "docs"
			read, err := b.(sdk.OperationsBinding).Operations().Call(ctx, call)
			if err != nil || !strings.Contains(string(read.Response), "order-125") {
				t.Fatal("restart", err)
			}

		})
	}
}

type ledgerHost struct{ *testHost }

func (h ledgerHost) Migrations() modulehost.MigrationRegistrar { return h }
func (ledgerHost) Driver() string                              { return "sqlite" }
func (ledgerHost) Schema() string                              { return "" }
func (h ledgerHost) ApplyOwnedMigrations(ctx context.Context, owner string, items []modulehost.SchemaMigration) error {
	return migration.ApplyOwnedMigrations(ctx, h.database, h.dialect, owner, items)
}
