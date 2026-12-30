package moduleassembly

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-connectors/catalog"
	"github.com/domainry/domainry-connectors/providers/collaboration/slack"
	"github.com/domainry/domainry-connectors/providers/google_workspace/google"
	"github.com/domainry/domainry-connectors/providers/payment/stripe"
	"github.com/domainry/domainry-foundation/modulehttp"
	identity "github.com/domainry/domainry-identity-sdk"
	sdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration-sdk/modulehost"
)

type browserTransport struct {
	connector.Transport
	hits atomic.Int32
}

func (b *browserTransport) RoundTripHTTP(_ context.Context, r connector.HTTPRequest) (connector.HTTPResponse, error) {
	if r.Method == "POST" && r.URL == "https://slack.com/api/auth.test" && strings.Join(r.SecretHeaders["Authorization"], "") == "Bearer rotated" {
		return connector.HTTPResponse{StatusCode: 200, Body: []byte(`{"ok":true,"team_id":"TFIXTURE","user_id":"fixture-private"}`)}, nil
	}
	if r.Method != "GET" || r.URL != "https://api.stripe.com/v1/balance" {
		return connector.HTTPResponse{}, fmt.Errorf("wrong probe")
	}
	n := b.hits.Add(1)
	expected := "Bearer synthetic"
	if n >= 3 {
		expected = "Bearer rotated"
	}
	if strings.Join(r.SecretHeaders["Authorization"], "") != expected {
		return connector.HTTPResponse{}, fmt.Errorf("wrong key version")
	}
	if n == 1 {
		return connector.HTTPResponse{StatusCode: 401, Body: []byte(`{"error":{"message":"fixture-private"}}`)}, nil
	}
	return connector.HTTPResponse{StatusCode: 200, Body: []byte(`{"livemode":true}`)}, nil
}

type browserHost struct {
	*testHost
	p modulehost.ProviderRegistry
}

func (b browserHost) Providers() modulehost.ProviderRegistry { return b.p }

type fixtureCipher struct{ testCipher }

func (fixtureCipher) DecryptSecretMaterial(_ context.Context, _, _ string, v string) (string, error) {
	return v, nil
}
func (browserHost) SecretCipher() modulehost.SecretMaterialCipher { return fixtureCipher{} }

// TestBrowserProbe is opt-in. The browser uses the public Module HTTP routes
// and a disposable SQLite installation. Identity and provider responses are fixtures.
func TestBrowserProbe(t *testing.T) {
	dir := os.Getenv("DOMAINRY_ADMIN_BROWSER_TEST_DIR")
	if dir == "" {
		t.Skip("set DOMAINRY_ADMIN_BROWSER_TEST_DIR to the admin workspace to run the browser contract")
	}

	tr := &browserTransport{}
	prov, err := stripe.New(tr)
	if err != nil {
		t.Fatal(err)
	}
	reg := connector.NewRegistry()
	if err = reg.Register(prov); err != nil {
		t.Fatal(err)
	}
	workspace, err := google.New(struct{ connector.Transport }{})
	if err != nil {
		t.Fatal(err)
	}
	if err = reg.Register(workspace); err != nil {
		t.Fatal(err)
	}
	team, err := slack.New(tr)
	if err != nil {
		t.Fatal(err)
	}
	if err = reg.Register(team); err != nil {
		t.Fatal(err)
	}
	reg.Freeze()
	options := developmentOptions()
	options.ConnectorCatalog = catalog.Definitions
	b, err := NewFactory(options).OpenModule(t.Context(), sdk.ApplicationRef{RuntimeID: "runtime-a"}, browserHost{openTestHost(t), reg})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(t.Context())
	if err := b.Requirements().SynchronizeConnections(t.Context(), []sdk.ConnectionRequirement{
		{TenantID: "tenant-a", Key: "mail", ConnectorKey: "email", ProviderKey: "smtp", Config: []byte("{}")},
	}); err != nil {
		t.Fatal(err)
	}
	a := b.(modulehttp.Provider).HTTPAdapters()[0].Handler()
	bundle := &identity.AccessBundle{ContractVersion: identity.CurrentPolicyBundleVersion, AuthorizationRevision: "revision-1", ExpiresAt: time.Now().UTC().Add(time.Hour), Subject: identity.Subject{TenantID: "tenant-a", SubjectID: "admin"}}
	for _, k := range []string{
		sdk.ActionIntegrationConnectorsList, sdk.ActionIntegrationConnectionsValidate,
		sdk.ActionIntegrationConnectionsUpsert, sdk.ActionIntegrationInvocationsList,
		sdk.ActionIntegrationConnectionsTestOperation, sdk.ActionIntegrationSecretsRotate,
		sdk.ActionIntegrationSecretsUpsert, sdk.ActionIntegrationSecretsList, sdk.ActionIntegrationAPIKeysList,
	} {
		i := strings.LastIndex(k, ".")
		bundle.FunctionGrants = append(bundle.FunctionGrants, identity.FunctionGrant{Resource: identity.ResourceType(k[:i]), Action: identity.Action(k[i+1:]), Effect: identity.EffectAllow})
		bundle.DataPolicies = append(bundle.DataPolicies, identity.DataPolicy{Key: k, Resource: identity.ResourceType(k[:i]), Action: identity.Action(k[i+1:]), Effect: identity.EffectAllow, DataScopes: []identity.DataScope{identity.DataScopeAll}})
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(identity.WithRequestIdentity(r.Context(), identity.RequestIdentity{Principal: identity.Principal{Known: true, TenantID: "tenant-a", UserID: "admin", AccessBundle: bundle}}))
		a.ServeHTTP(w, r)
	}))
	defer srv.Close()
	c := exec.CommandContext(t.Context(), "node", "--test", "tests/connection-probe.browser.mjs")
	c.Dir = dir
	c.Env = append(os.Environ(), "DOMAINRY_PROBE_TEST_SERVER="+srv.URL)
	output, err := c.CombinedOutput()
	if err != nil {
		t.Fatalf("admin browser test: %v\n%s", err, output)
	}
	if got := tr.hits.Load(); got != 4 {
		t.Fatalf("unexpected number of provider requests: %d", got)
	}
}
