package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-connectors/providers/collaboration/slack"
	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

type slackProbe struct {
	connector.Transport
	t               *testing.T
	calls           int
	token, response string
}

func (p *slackProbe) RoundTripHTTP(_ context.Context, req connector.HTTPRequest) (connector.HTTPResponse, error) {
	p.calls++
	if req.Method != "POST" || req.URL != "https://slack.com/api/auth.test" || string(req.Body) != "{}" ||
		strings.Join(req.SecretHeaders["Authorization"], "") != "Bearer "+p.token || len(req.Headers["Authorization"]) != 0 {
		p.t.Fatal("unexpected Slack probe request")
	}
	return connector.HTTPResponse{StatusCode: 200, Body: []byte(p.response)}, nil
}

func TestSavedSlackCredentialProbe(t *testing.T) {
	ctx := t.Context()
	db, d := webPushTestDatabase(t, "slack-probe")
	tr := &slackProbe{t: t, token: "fixture-private-old", response: `{"ok":false,"error":"private_diagnostic"}`}
	adapter, err := slack.New(tr)
	if err != nil {
		t.Fatal(err)
	}
	cipher := &refreshTestCipher{}
	delivery := NewDeliveryStore(db, d, deliveryTestProviders{adapter}, NewSecretResolver(db, d, cipher))
	management := NewManagementStore(db, d, cipher, delivery)
	if _, err = management.UpsertSecret(ctx, "tenant-a", "bot", "admin", sdk.SecretInput{Kind: "token", Value: tr.token}); err != nil {
		t.Fatal(err)
	}
	if _, err = management.UpsertConnection(ctx, "tenant-a", "team", "admin", sdk.ConnectionInput{Status: "active", ConnectorKey: "collaboration", ProviderKey: "slack", SecretRefs: map[string]string{"bot_token": "secret:bot"}}); err != nil {
		t.Fatal(err)
	}
	if tr.calls != 0 {
		t.Fatal("saving the connection contacted Slack")
	}
	probe := func() (sdk.ConnectionTestResult, error) {
		return management.TestConnection(ctx, "tenant-a", "team", sdk.ConnectionTestRequest{Operation: "test_connection"})
	}
	failed, err := probe()
	if err == nil || failed.Receipt.Status != "failed" || failed.Receipt.ErrorCode != "probe_failed" || tr.calls != 1 {
		t.Fatalf("Slack HTTP 200 with ok=false: %+v %v calls=%d", failed.Receipt, err, tr.calls)
	}
	tr.token = "fixture-private-new"
	if _, err = management.RotateSecret(ctx, "tenant-a", "bot", "admin", sdk.SecretInput{Kind: "token", Value: tr.token}); err != nil {
		t.Fatal(err)
	}
	tr.response = `{"ok":true,"team_id":"private-team","user_id":"private-user"}`
	success, err := probe()
	if err != nil || success.Receipt.Status != "succeeded" || tr.calls != 2 {
		t.Fatalf("Slack re-test: %+v %v calls=%d", success.Receipt, err, tr.calls)
	}
	check := func(tenant string, requirements ...string) string {
		return management.ReleaseCheck(ctx, tenant, "team", "collaboration", "slack", requirements)
	}
	if got := check("tenant-a", "probe:workspace"); got != "unverified_workspace" {
		t.Fatal(got)
	}
	if got := check("tenant-a"); got != "ready" {
		t.Fatal("tested active connection rejected", got)
	}
	if check("tenant-a", "event:future") == "ready" || check("tenant-b") == "ready" || check("tenant-a", "resource:contact:order") == "ready" || check("tenant-a", "config:bucket") == "ready" || check("tenant-a", "secret:webhook_secret") == "ready" {
		t.Fatal("unverified resource")
	}
	verify := func(input string) sdk.ConnectionTestResult {
		result, err := management.TestConnection(ctx, "tenant-a", "team", sdk.ConnectionTestRequest{Input: json.RawMessage(input)})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	if _, err := management.TestConnection(ctx, "tenant-a", "team", sdk.ConnectionTestRequest{Input: json.RawMessage(`{"url":"https://example.org"}`)}); err == nil || tr.calls != 2 {
		t.Fatal("arbitrary input reached provider")
	}
	tr.response = `{"ok":true,"team_id":"TFIXTURE","user_id":"private-user"}`
	if r := verify(`{"expected_workspace_id":"TDIFFERENT"}`); r.Receipt.ErrorCode != "resource_mismatch" || r.Receipt.Status != "failed" {
		t.Fatal("wrong Slack team passed", r.Receipt)
	}
	if r := verify(`{"expected_workspace_id":"TFIXTURE"}`); r.Receipt.ResultRef != "resource:workspace" || r.Receipt.Status != "succeeded" {
		t.Fatal("matching team", r.Receipt)
	}
	if got := check("tenant-a", "probe:workspace"); got != "ready" {
		t.Fatal(got)
	}
	if tr.calls != 4 {
		t.Fatal("unexpected Slack requests")
	}
	ops := NewOperationsStore(db, d, delivery, nil, newTestDefinitionStore())
	rows, err := ops.ListInvocations(ctx, model.InvocationQuery{TenantID: "tenant-a", ConnectionKey: "team", Operation: connectionTestOperation})
	if err != nil || len(rows) != 4 || rows[0].Metadata["resource_check"] != "resource:workspace" || rows[1].Metadata["resource_check"] != "resource_mismatch" || rows[2].InvocationID != success.Receipt.MessageID || rows[2].Metadata["credential_changed"] != false || rows[3].Metadata["credential_changed"] != true {
		t.Fatal("Slack probe history did not track rotation", err)
	}
	data, err := json.Marshal(rows)
	if err != nil || strings.Contains(string(data), "private") || strings.Contains(string(data), "TFIXTURE") || strings.Contains(string(data), "TDIFFERENT") {
		t.Fatal("Slack diagnostics leaked into probe history")
	}
}
