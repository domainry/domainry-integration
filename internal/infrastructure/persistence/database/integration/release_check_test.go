package integration

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-orm/query"
)

func TestReleaseManifestConnectionAcceptsFirstProbeAndPreservesItOnRestart(t *testing.T) {
	ctx := t.Context()
	db, dialect := webPushTestDatabase(t, "release-manifest")
	providers := deliveryTestProviders{&connectionTestReceiptProvider{}}
	manifest := NewRequirementsStore(db, dialect, providers, newTestDefinitionStore())
	store := NewManagementStore(db, dialect, nil, NewDeliveryStore(db, dialect, providers, emptyDeliveryTestSecrets{}))
	requirements := []model.ConnectionRequirement{{
		TenantID: "tenant-a", Key: "inbox", ConnectorKey: "mail", ProviderKey: "route_probe", Status: "active", Config: []byte("{}"),
	}}
	sync := func() {
		t.Helper()
		if err := manifest.SynchronizeConnections(ctx, requirements); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want string) {
		t.Helper()
		if got := store.ReleaseCheck(ctx, "tenant-a", "inbox", "mail", "route_probe", nil); got != want {
			t.Fatalf("release status %q, want %q", got, want)
		}
	}
	sync()
	check("probe_required")
	if _, err := store.TestConnection(ctx, "tenant-a", "inbox", sdk.ConnectionTestRequest{}); err != nil {
		t.Fatal(err)
	}
	check("ready")
	sync()
	check("ready")
	requirements[0].Name = "Changed"
	sync()
	check("probe_stale")
}

func TestReleaseEnvironmentReferencesAreNotAccountMaterials(t *testing.T) {
	store, _, _, _ := setupOAuthStore(t)
	const key = "DOMAINRY_TEST_DEPLOYMENT_CREDENTIAL"
	c := sdk.Connection{TenantID: "tenant-a", SecretRefs: map[string]string{"token": "env:" + key}}
	t.Setenv(key, "")
	if result, err := store.credentialReadiness(t.Context(), c, true); err != nil || result.state != "credential_unavailable" {
		t.Fatal("accepted a missing environment secret")
	}
	t.Setenv(key, "private-fixture")
	if result, err := store.credentialReadiness(t.Context(), c, true); err != nil || result.state != "configured" {
		t.Fatal("configured environment secret refused")
	}
	if result, err := store.credentialReadiness(t.Context(), c, false); err != nil || result.state != "unconfigured" {
		t.Fatal("personal account accepted an environment secret")
	}
}

func TestReleaseRechecksCurrentProviderGrantAndCredential(t *testing.T) {
	ctx := t.Context()
	store, provider, subject, _ := setupOAuthStore(t)
	_, state := startOAuthStore(t, store, subject)
	result, err := store.CompleteOAuthAuthorization(ctx, subject, sdk.OAuthAuthorizationCallback{State: state, Code: "accepted"})
	if err != nil {
		t.Fatal(err)
	}
	tenant, key := subject.TenantID, result.Account.Key
	check := func(want string) {
		t.Helper()
		before := provider.probes
		if got := store.ReleaseCheck(ctx, tenant, key, "crm", "probe", []string{"oauth:lookup"}); got != want || provider.probes != before {
			t.Fatalf("release check = %q, want %q without dispatch", got, want)
		}
	}
	if got := store.ReleaseCheck(ctx, "another-tenant", key, "crm", "probe", nil); got != "connection_missing_or_inactive" {
		t.Fatal("account from another tenant affected release")
	}
	check("probe_required")
	if _, err := store.TestConnection(ctx, tenant, key, sdk.ConnectionTestRequest{}); err != nil {
		t.Fatal(err)
	}
	check("ready")
	if got := store.ReleaseCheck(ctx, tenant, key, "crm", "probe", []string{"oauth:unknown"}); got != "operation_unavailable" {
		t.Fatal("provider without required operation accepted")
	}
	original := store.delivery.providers
	store.delivery.providers = deliveryTestProviders{struct{ connector.Adapter }{provider}}
	check("probe_unsupported")
	store.delivery.providers = deliveryTestProviders{&connectionTestReceiptProvider{}}
	check("provider_unavailable")
	store.delivery.providers = original
	if err := store.saveConnectionGrant(ctx, tenant, key, []string{"write"}); err != nil {
		t.Fatal(err)
	}
	check("oauth_missing_lookup")
	if err := store.saveConnectionGrant(ctx, tenant, key, []string{"read"}); err != nil {
		t.Fatal(err)
	}
	check("ready")
	c, err := store.GetConnection(ctx, tenant, key)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate time passing after the successful probe, without changing
	// the credential revision or waiting for the original one-hour expiry.
	secret := strings.TrimPrefix(c.SecretRefs["access_token"], "secret:")
	statement, args, err := query.NewUpdateBuilder(store.dialect, "_integration_secrets").
		Set("expires_at", time.Now().Add(-time.Minute).UnixMilli()).
		Where(query.And(query.Equal("tenant_id", tenant), query.Equal("secret_key", secret))).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.database.ExecContext(ctx, statement, args...); err != nil {
		t.Fatal(err)
	}
	check("credential_expired")
	if provider.calls != 1 || provider.probes != 1 {
		t.Fatal("release check performed an extra OAuth exchange or probe")
	}
}

func TestRejectInvalidReleaseReceipts(t *testing.T) {
	const stamp = `{"tester_succeeded":true,"connection_updated_at":"current","credential_revision":"2"`
	for _, tc := range []struct {
		raw, status string
		age         time.Duration
	}{
		{stamp + "}", "failed", 0}, {stamp + "}", "succeeded", 25 * time.Hour},
		{`{"connection_updated_at":"current","credential_revision":"1"}`, "succeeded", 0},
		{stamp + `,"kind":"development-capture-v1"}`, "succeeded", 0},
		{stamp + `,"configuration_only":true}`, "succeeded", 0},
		{stamp + `,"capture":true}`, "succeeded", 0},
		{stamp + `,"external_verified":false}`, "succeeded", 0},
		{stamp + `,"connected":false}`, "succeeded", 0},
		{stamp + `,"partial":true}`, "succeeded", 0},
		{stamp + `,"livemode":false}`, "succeeded", 0},
	} {
		if releaseReceipt(tc.status, tc.raw, "current", "2", tc.age) == "ready" {
			t.Fatal(tc)
		}
	}
}

func TestToolReleaseBindings(t *testing.T) {
	cfg := map[string]any{"allowed_tools": []any{"forecast"}, "tools": map[string]any{"lookup": map[string]any{"effect": "read", "slug": "DATA_FETCH", "version": "20261201_01"}}}
	if !toolBound(cfg, "mcp", "forecast", "approved") || toolBound(cfg, "mcp", "other", "approved") || toolBound(cfg, "mcp", "forecast", "read") || !toolBound(cfg, "composio", "lookup", "read") || toolBound(cfg, "composio", "lookup", "write") || toolBound(cfg, "composio", "other", "read") {
		t.Fatal("tool alias/effect mismatch")
	}
}

func TestGrantAlternatives(t *testing.T) {
	for raw, want := range map[string]bool{`["read","write"]`: true, `["admin"]`: true, `["read"]`: false, `null`: false, "bad": false} {
		if grantMatches(sql.NullString{String: raw, Valid: true}, [][]string{{"read", "write"}, {"admin"}}) != want {
			t.Fatal(raw)
		}
	}
}

func TestReleaseRequiresSpecificProbeFacts(t *testing.T) {
	const prefix = `{"connection_updated_at":"now","credential_revision":"2"`
	for suffix, want := range map[string]string{
		`}`:                         "external_unverified",
		`,"tester_succeeded":true}`: "unverified_live",
		`,"tester_succeeded":true,"livemode":true}`:                                             "unverified_price",
		`,"tester_succeeded":true,"livemode":true,"price_checked":true}`:                        "unverified_webhook",
		`,"tester_succeeded":true,"livemode":true,"price_checked":true,"webhook_checked":true}`: "ready",
	} {
		if actual := releaseReceipt("succeeded", prefix+suffix, "now", "2", 0, "live", "price", "webhook"); actual != want {
			t.Fatal(actual, want)
		}
	}
}
