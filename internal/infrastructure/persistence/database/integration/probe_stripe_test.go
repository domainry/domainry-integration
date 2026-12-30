package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-connectors/providers/payment/stripe"
	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

type balanceProbe struct {
	connector.Transport
	calls  int
	during func()
	t      *testing.T
	status int
	key    string
}

func (p *balanceProbe) RoundTripHTTP(_ context.Context, r connector.HTTPRequest) (connector.HTTPResponse, error) {
	p.calls++
	if p.during != nil {
		p.during()
	}
	if r.Method != "GET" || r.URL != "https://api.stripe.com/v1/balance" || len(r.Body) != 0 || strings.Join(r.SecretHeaders["Authorization"], "") != "Bearer "+p.key {
		p.t.Fatal("unexpected Stripe request")
	}
	return connector.HTTPResponse{StatusCode: p.status, Body: []byte(`{"livemode":false,"error":{"message":"private detail"}}`)}, nil
}
func TestSavedStripeCredentialProbe(t *testing.T) {
	db, d := webPushTestDatabase(t, "stripe-probe")
	transport := &balanceProbe{t: t, status: 200, key: "fixture-one"}
	provider, err := stripe.New(transport)
	if err != nil {
		t.Fatal(err)
	}
	cipher := &refreshTestCipher{}
	resolver := NewSecretResolver(db, d, cipher)
	delivery := NewDeliveryStore(db, d, deliveryTestProviders{provider}, resolver)
	store := NewManagementStore(db, d, cipher, delivery)
	ctx := t.Context()
	if _, err = store.UpsertSecret(ctx, "tenant-a", "payment", "actor", sdk.SecretInput{Kind: "token", Value: transport.key}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.UpsertConnection(ctx, "tenant-a", "payment", "actor", sdk.ConnectionInput{ConnectorKey: "payment", ProviderKey: "stripe", SecretRefs: map[string]string{"api_key": transport.key}}); err == nil {
		t.Fatal("stored plaintext in references")
	}
	_, err = store.UpsertConnection(ctx, "tenant-a", "payment", "actor", sdk.ConnectionInput{ConnectorKey: "payment", ProviderKey: "stripe", SecretRefs: map[string]string{"api_key": "secret:payment"}})
	if err != nil {
		t.Fatal(err)
	}
	probe := func(op string) (sdk.ConnectionTestResult, error) {
		return store.TestConnection(ctx, "tenant-a", "payment", sdk.ConnectionTestRequest{Operation: op, Confirm: true})
	}
	if _, err = probe("create_payment"); err == nil || transport.calls != 0 {
		t.Fatal("accepted business operation")
	}
	result, err := probe("test_connection")
	if err != nil || result.Receipt.Status != "succeeded" || !strings.Contains(string(result.Response), `"livemode":false`) {
		t.Fatalf("probe: %+v %v", result, err)
	}
	data, _ := json.Marshal(result)
	if strings.Contains(string(data), transport.key) || strings.Contains(string(data), "private detail") {
		t.Fatal("leaked provider material")
	}
	transport.key = "fixture-two"
	if _, err = store.RotateSecret(ctx, "tenant-a", "payment", "actor", sdk.SecretInput{Kind: "token", Value: transport.key}); err != nil {
		t.Fatal(err)
	}
	ops := NewOperationsStore(db, d, delivery, nil, newTestDefinitionStore())
	history, err := ops.ListInvocations(ctx, model.InvocationQuery{TenantID: "tenant-a", Operation: connectionTestOperation})
	if err != nil || len(history) != 1 || history[0].Metadata["credential_changed"] != true || history[0].Metadata["credential_revision"] != nil {
		t.Fatalf("rotation not reflected in probe history: %+v %v", history, err)
	}
	item, err := ops.GetInvocation(ctx, "tenant-a", result.Receipt.MessageID)
	if err != nil || item.Metadata["credential_changed"] != true || item.Metadata["credential_revision"] != nil {
		t.Fatalf("stale probe detail: %+v %v", item, err)
	}
	transport.status = 401
	result, err = probe("test_connection")
	if err == nil || result.Receipt.Status != "failed" || result.Receipt.ErrorCode != "probe_failed" || transport.calls != 2 {
		t.Fatalf("expected failed second probe, got %+v %v", result, err)
	}

	transport.status = 200
	transport.during = func() {
		if _, err := store.RotateSecret(ctx, "tenant-a", "payment", "actor", sdk.SecretInput{Kind: "token", Value: "fixture-three"}); err != nil {
			t.Fatal(err)
		}
	}
	result, err = probe("test_connection")
	if err == nil || result.Receipt.Status != "failed" || transport.calls != 3 {
		t.Fatal("accepted probe after concurrent key change")
	}
}
