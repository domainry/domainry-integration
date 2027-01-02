package integration

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-foundation/requestcontext"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

type connectionTestReceiptProvider struct {
	providerAccountRouteTestProvider
	err     error
	details json.RawMessage
}

func (p *connectionTestReceiptProvider) TestConnection(context.Context, connector.TestConnectionRequest) (connector.TestConnectionResult, error) {
	if p.details != nil {
		return connector.TestConnectionResult{Connected: true, Details: p.details}, nil
	}
	return connector.TestConnectionResult{
		Connected: p.err == nil,
		Details:   json.RawMessage(`{"value":"provider-private-test-result"}`),
	}, p.err
}

func TestManagementConnectionTestRecordsSafeTenantScopedHistory(t *testing.T) {
	db, dialect := webPushTestDatabase(t, "connection-test-history")
	provider := &connectionTestReceiptProvider{}
	delivery := NewDeliveryStore(db, dialect, deliveryTestProviders{provider: provider}, emptyDeliveryTestSecrets{})
	management := NewManagementStore(db, dialect, nil, delivery)
	ctx := requestcontext.WithRequestID(t.Context(), "connection-test-request")
	connection, err := management.UpsertConnection(ctx, "tenant-a", "mail", "admin-a", integrationsdk.ConnectionInput{ConnectorKey: "mail", ProviderKey: "route_probe"})
	if err != nil {
		t.Fatal(err)
	}
	success, err := management.TestConnection(ctx, "tenant-a", "mail", integrationsdk.ConnectionTestRequest{})
	if err != nil {
		t.Fatal(err)
	}
	provider.err = connector.PermanentError("mail.authentication_failed", errors.New("credential in provider error"))
	failed, err := management.TestConnection(ctx, "tenant-a", "mail", integrationsdk.ConnectionTestRequest{})
	if err == nil || failed.Receipt.Status != integrationsdk.DeliveryStatusFailed {
		t.Fatal("expected failed probe", err)
	}
	operations := NewOperationsStore(db, dialect, delivery, nil, newTestDefinitionStore())
	query := integrationmodel.InvocationQuery{TenantID: "tenant-a", ConnectionKey: "mail", Operation: connectionTestOperation}
	rows, err := operations.ListInvocations(ctx, query)
	if err != nil || len(rows) != 2 {
		t.Fatalf("read test history: result count=%d err=%v", len(rows), err)
	}
	if rows[0].InvocationID != failed.Receipt.MessageID || rows[1].InvocationID != success.Receipt.MessageID ||
		rows[0].Error != "integration.connection_test_failed.permanent" || rows[0].Status != "failed" || rows[1].Status != "succeeded" ||
		rows[0].RequestRef != "connection-test-request" || rows[0].Metadata["connection_updated_at"] != connection.UpdatedAt ||
		rows[0].UpdatedAt == "" {
		t.Fatal("test outcomes are not tied to the tested configuration and request")
	}
	body, err := json.Marshal(rows)
	if err != nil || strings.Contains(string(body), "provider-private") || strings.Contains(string(body), "credential in provider error") {
		t.Fatal("probe material entered invocation history")
	}
	query.Limit = 1
	latest, err := operations.ListInvocations(ctx, query)
	if err != nil || len(latest) != 1 || latest[0].InvocationID != failed.Receipt.MessageID {
		t.Fatalf("latest test query returned %d rows: %v", len(latest), err)
	}
	if ordinary, err := operations.ListInvocations(ctx, integrationmodel.InvocationQuery{TenantID: "tenant-a"}); err != nil || len(ordinary) != 0 {
		t.Fatalf("test receipts contaminated business invocation history: %d, %v", len(ordinary), err)
	}
	query.TenantID = "tenant-b"
	if foreign, err := operations.ListInvocations(ctx, query); err != nil || len(foreign) != 0 {
		t.Fatalf("test receipts crossed tenant boundary: %d, %v", len(foreign), err)
	}
	worker := &WorkerStore{database: db, dialect: dialect}
	if candidates, err := worker.failedInvocationsAcrossTenants(ctx, 10, time.Now()); err != nil || len(candidates) != 0 {
		t.Fatalf("management probe entered background reconciliation: %d, %v", len(candidates), err)
	}
}

func TestProbeHistoryUsesSameProviderFactsAsImmediateResult(t *testing.T) {
	db, d := webPushTestDatabase(t, "probe-facts")
	provider := &connectionTestReceiptProvider{}
	delivery := NewDeliveryStore(db, d, deliveryTestProviders{provider}, emptyDeliveryTestSecrets{})
	management := NewManagementStore(db, d, nil, delivery)
	ops := NewOperationsStore(db, d, delivery, nil, newTestDefinitionStore())
	ctx := t.Context()
	if _, err := management.UpsertConnection(ctx, "tenant-a", "mail", "admin", integrationsdk.ConnectionInput{ConnectorKey: "mail", ProviderKey: "route_probe", Status: "active"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		details, status string
		configured      bool
	}{
		{`{"external_verified":false}`, "succeeded", true},
		{`{"provider_status":"configured"}`, "succeeded", true},
		{`{"configuration_only":true}`, "succeeded", true},
		{`{"partial":true,"external_verified":true}`, "failed", false},
		{`{"external_verified":"false"}`, "failed", false},
		{`{"connected":null}`, "failed", false},
		{`{"livemode":"test"}`, "failed", false},
		{`{"external_verified":false,"external_verified":true}`, "failed", false},
		{`{"configuration_only":false,"partial":false,"external_verified":true}`, "succeeded", false},
		{`{"check_failure":"webhook_events","price_checked":true,"private":"secret"}`, "failed", false},
		{`{"connected":false}`, "failed", false},
	} {
		provider.details = json.RawMessage(tc.details)
		result, err := management.TestConnection(ctx, "tenant-a", "mail", integrationsdk.ConnectionTestRequest{})
		if err != nil || string(result.Receipt.Status) != tc.status {
			t.Fatalf("unexpected probe status for %s: %v %v", tc.details, result.Receipt, err)
		}
		item, err := ops.GetInvocation(ctx, "tenant-a", result.Receipt.MessageID)
		if strings.Contains(tc.details, "webhook_events") && (item.Metadata["check_failure"] != "webhook_events" || item.Metadata["price_checked"] != true || item.Metadata["private"] != nil) {
			t.Fatal("unsafe or incomplete resource history")
		}
		if err != nil || item.Status != tc.status || (item.Metadata["configuration_only"] == true) != tc.configured {
			t.Fatalf("history disagrees for %s: %v %v", tc.details, item, err)
		}
		want := "ready"
		if tc.configured {
			want = "external_unverified"
		} else if tc.status == "failed" {
			want = "probe_failed"
		}
		if got := management.ReleaseCheck(ctx, "tenant-a", "mail", "mail", "route_probe", nil); got != want {
			t.Fatalf("release status for %s = %q, want %q", tc.details, got, want)
		}
	}
}
