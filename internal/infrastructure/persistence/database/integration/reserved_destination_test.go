package integration

import (
	"errors"
	"testing"

	connector "github.com/domainry/domainry-connector-sdk"
	webhook "github.com/domainry/domainry-connectors/providers/webhook/http"
	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
)

func TestStandardDeploymentRejectsCopiedCaptureBeforeIO(t *testing.T) {
	ctx := t.Context()
	db, d := webPushTestDatabase(t, "copied-preview")
	adapter, err := webhook.New(struct{ connector.Transport }{})
	if err != nil {
		t.Fatal(err)
	}
	providers := deliveryTestProviders{adapter}
	delivery := NewDeliveryStore(db, d, providers, emptyDeliveryTestSecrets{})
	management := NewManagementStore(db, d, nil, delivery)
	requirements := NewRequirementsStore(db, d, providers, newTestDefinitionStore())
	declaration := model.ConnectionRequirement{TenantID: "tenant-a", Key: "out", ConnectorKey: "webhook", ProviderKey: "http", Status: "active", Config: []byte(`{"url":"https://capture.invalid/outbound"}`)}
	if err := requirements.SynchronizeConnections(ctx, []model.ConnectionRequirement{declaration}); !errors.Is(err, capture.ErrDenied) {
		t.Fatal("manifest", err)
	}
	if _, err := management.UpsertConnection(ctx, "tenant-a", "out", "admin", sdk.ConnectionInput{ConnectorKey: "webhook", ProviderKey: "http", Config: capture.Defaults("webhook")}); !errors.Is(err, capture.ErrDenied) {
		t.Fatal("manual save", err)
	}
	declaration.Config = []byte(`{"url":"https://example.org/outbound"}`)
	if err := requirements.SynchronizeConnections(ctx, []model.ConnectionRequirement{declaration}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE _integration_connections SET config_json='{"url":"https://capture.invalid/outbound"}' WHERE connection_key='out'`); err != nil {
		t.Fatal(err)
	}
	if err := requirements.SynchronizeConnections(ctx, []model.ConnectionRequirement{declaration}); !errors.Is(err, capture.ErrDenied) {
		t.Fatal("saved override", err)
	}
	if _, err := management.TestConnection(ctx, "tenant-a", "out", sdk.ConnectionTestRequest{Operation: "test_connection", Confirm: true}); !errors.Is(err, capture.ErrDenied) {
		t.Fatal("probe", err)
	}
	if _, err := delivery.Accept(ctx, model.DeliveryRequest{TenantID: "tenant-a", ConnectionKey: "out", ConnectorKey: "webhook", MessageID: "message-1", Operation: "send", Payload: []byte("{}")}); !errors.Is(err, capture.ErrDenied) {
		t.Fatal("send", err)
	}
}
