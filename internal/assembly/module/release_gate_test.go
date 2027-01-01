package moduleassembly

import (
	"context"
	"testing"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-connectors/providers/payment/stripe"
	sdk "github.com/domainry/domainry-integration-sdk"
)

// Exercise the same verifier installed by a generated project. The Stripe
// adapter is real, its transport and the credentials are local fixtures.
func TestInstalledReleaseCheckTracksManagedCredential(t *testing.T) {
	ctx := t.Context()
	tr := &browserTransport{}
	provider, err := stripe.New(tr)
	if err != nil {
		t.Fatal(err)
	}
	registry := connector.NewRegistry()
	if err := registry.Register(provider); err != nil {
		t.Fatal(err)
	}
	registry.Freeze()
	var verify func(context.Context, string, string, string, string, []string) string
	options := Options{
		InstallReleaseCheck: func(check func(context.Context, string, string, string, string, []string) string) {
			verify = check
		},
	}
	binding, err := NewFactory(options).OpenModule(ctx, sdk.ApplicationRef{RuntimeID: "runtime-a"}, browserHost{openTestHost(t), registry})
	if err != nil {
		t.Fatal(err)
	}
	defer binding.Close(ctx)
	if verify == nil {
		t.Fatal("release verifier was not installed")
	}
	const tenant, key = "tenant-a", "checkout"
	management := binding.(sdk.ManagementBinding).Management()
	check := func(want string) {
		t.Helper()
		before := tr.hits.Load()
		if got := verify(ctx, tenant, key, "payment", "stripe", nil); got != want {
			t.Fatalf("release check = %q, want %q", got, want)
		}
		if tr.hits.Load() != before {
			t.Fatal("release check dispatched a provider request")
		}
	}
	saveSecret := func(value string) {
		t.Helper()
		if _, err := management.UpsertSecret(ctx, tenant, "payment-key", "admin", sdk.SecretInput{Kind: "api_key", Value: value}); err != nil {
			t.Fatal(err)
		}
	}
	saveConnection := func(status string) {
		t.Helper()
		if _, err := management.UpsertConnection(ctx, tenant, key, "admin", sdk.ConnectionInput{
			ConnectorKey: "payment", ProviderKey: "stripe", Status: status,
			SecretRefs: map[string]string{"api_key": "secret:payment-key"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	probe := func(want sdk.DeliveryStatus) {
		t.Helper()
		result, err := management.TestConnection(ctx, tenant, key, sdk.ConnectionTestRequest{Operation: "test_connection", Confirm: true})
		if result.Receipt.Status != want || (want == sdk.DeliveryStatusSucceeded && err != nil) {
			t.Fatalf("probe status = %q, want %q, error %v", result.Receipt.Status, want, err)
		}
	}
	check("connection_missing_or_inactive")
	saveSecret("synthetic")
	saveConnection("configured")
	check("connection_missing_or_inactive")
	saveConnection("active")
	check("probe_required")
	probe(sdk.DeliveryStatusFailed)
	check("probe_failed")
	probe(sdk.DeliveryStatusSucceeded)
	check("ready")
	saveSecret("rotated")
	check("probe_stale")
	probe(sdk.DeliveryStatusSucceeded)
	check("ready")
	if tr.hits.Load() != 3 {
		t.Fatal("expected exactly three explicit Stripe balance probes")
	}
}
