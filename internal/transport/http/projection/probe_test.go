package projection

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	sdk "github.com/domainry/domainry-integration-sdk"
)

func TestPublicProbeFiltersDiagnostics(t *testing.T) {
	result := Probe(sdk.ConnectionTestResult{
		Connection: sdk.Connection{Key: "mail", Config: map[string]any{"url": "private"}, SecretRefs: map[string]string{"token": "private"}},
		Response:   json.RawMessage(`{"connected":true,"livemode":false,"price_checked":true,"webhook_checked":true,"check_failure":"private","provider_account":"private","external_verified":"private","provider_status":"private"}`),
	})
	raw, _ := json.Marshal(result)
	if strings.Contains(string(raw), "private") || !strings.Contains(string(raw), `"livemode":false`) || !strings.Contains(string(raw), `"price_checked":true`) || !strings.Contains(string(raw), `"webhook_checked":true`) || !strings.Contains(string(raw), `"check_failure":"unknown"`) || result.Connection.Key != "mail" {
		t.Fatal("unsafe probe projection")
	}
}

func TestPublicProbePreservesOnlySafeNegativeFacts(t *testing.T) {
	for _, tc := range []struct{ details, want string }{
		{`{"configuration_only":true,"token":"private"}`, `{"provider_status":"configured"}`},
		{`{"partial":true,"account":"private"}`, `{"check_failure":"partial"}`},
		{`{"external_verified":"private"}`, `{"check_failure":"invalid_response"}`},
		{`{"connected":false,"connected":true}`, `{"check_failure":"invalid_response"}`},
		{`{"check_failure":null}`, `{"check_failure":"invalid_response"}`},
		{`{"provider_status":22}`, `{"check_failure":"invalid_response"}`},
		{`{"capture":"false"}`, `{"check_failure":"invalid_response"}`},
		{`{"livemode":false}{"livemode":true}`, `{"check_failure":"invalid_response"}`},
		{`{"connected":`, `{"check_failure":"invalid_response"}`},
		{`{"metadata":{"connected":false,"account":"private"}}`, `{}`},
		{``, `{}`},
	} {
		got := Probe(sdk.ConnectionTestResult{Response: json.RawMessage(tc.details)})
		if string(got.Response) != tc.want {
			t.Errorf("projected details %s, want %s", got.Response, tc.want)
		}
	}
}

func TestProbeResponsePreservesOnlyRecordedNegativeChecks(t *testing.T) {
	failure := errors.New("sensitive")
	value := sdk.ConnectionTestResult{Operation: "test_connection", Receipt: sdk.DeliveryReceipt{MessageID: "test-1", Status: sdk.DeliveryStatusFailed}, Response: json.RawMessage(`{"error":"sensitive"}`)}
	if _, err := ProbeResponse(value, failure); err == nil {
		t.Fatal("suppressed storage error")
	}
	value.Receipt.ErrorCode = "probe_failed"
	result, err := ProbeResponse(value, failure)
	if err != nil || result.Receipt != value.Receipt || string(result.Response) != "{}" {
		t.Fatal("lost negative check or exposed diagnostics")
	}
}
