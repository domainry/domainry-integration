package capture

import (
	"errors"
	"testing"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	webhook "github.com/domainry/domainry-connectors/providers/webhook/http"
)

func TestHTTPOutcomesUseProviderClassification(t *testing.T) {
	for _, code := range []int{204, 429, 503} {
		p, err := webhook.New(Transport{HTTPStatus: code})
		if err != nil {
			t.Fatal(err)
		}
		policy, _ := NewPolicy("tenant", map[string]string{"hook": "webhook/http"})
		ctx, s, _ := policy.Begin(t.Context(), "tenant", "hook", "webhook", "http", "send", "ref")
		_, err = p.Call(ctx, connector.CallRequest{ConnectorKey: "webhook", ProviderKey: "http", OperationKey: "send", ContractSHA256: webhook.Send.ContractSHA256, Mode: connector.ModeEnqueue, Delivery: true, Connection: connector.Connection{ConnectorKey: "webhook", ProviderKey: "http", Key: "hook", TenantID: "tenant", Config: Defaults("webhook")}, RequestRef: "ref", Payload: []byte(`{"id":"example"}`)})
		class, _ := connector.ErrorClassificationOf(err)
		if !s.Observed || (code == 204 && err != nil) || (code == 429 && class != connector.ErrorRetryable) || (code == 503 && class != connector.ErrorUncertain) {
			t.Fatalf("code=%d err=%v scope=%+v", code, err, s)
		}
	}
}
func TestTransportNeverDelegates(t *testing.T) {
	tr := Transport{}
	policy, _ := NewPolicy("tenant", map[string]string{"hook": "webhook/http"})
	ctx, s, _ := policy.Begin(t.Context(), "tenant", "hook", "webhook", "http", "send", "ref")
	for _, r := range []connector.HTTPRequest{{URL: "https://example.org"}, {URL: URL, SecretQuery: map[string]string{"key": "x"}}, {URL: URL, SecretHeaders: map[string][]string{"token": {"x"}}}} {
		if _, err := tr.RoundTripHTTP(ctx, r); !errors.Is(err, ErrDenied) {
			t.Fatal("unexpected destination accepted")
		}
	}
	if _, err := tr.RoundTripHTTP(t.Context(), connector.HTTPRequest{URL: URL}); !errors.Is(err, ErrDenied) {
		t.Fatal("accepted unscoped request")
	}
	if _, err := tr.ExecuteSQL(ctx, connector.SQLRequest{}); !errors.Is(err, ErrDenied) {
		t.Fatal("SQL allowed")
	}
	if _, err := tr.SendSMTP(ctx, connector.SMTPRequest{Host: Host}); !errors.Is(err, ErrDenied) {
		t.Fatal("wrong operation accepted")
	}
	if s.Observed {
		t.Fatal("denied requests recorded as sent")
	}
}

func TestCapturePreviewExpires(t *testing.T) {
	p, _ := NewPolicy("tenant", map[string]string{"hook": "webhook/http"})
	if _, _, err := p.Begin(t.Context(), "tenant", "hook", "webhook", "http", "send", ""); err == nil {
		t.Fatal("missing invocation identity")
	}
	_, s, err := p.Begin(t.Context(), "tenant", "hook", "webhook", "http", "send", "ref")
	if err != nil || s.Verify(nil) == nil {
		t.Fatal("accepted missing observation")
	}
	s.Observed = true
	m := s.Metadata()
	if ProjectEvidence(m, time.Now())["bytes"] == nil {
		t.Fatal("missing preview")
	}
	expired := ProjectEvidence(m, time.Now().Add(25*time.Hour))
	if expired["expired"] != true || len(expired) != 2 {
		t.Fatal("expired evidence disclosed")
	}
}

func TestStandardHostRejectsPreviewDestination(t *testing.T) {
	for _, tc := range []struct {
		kind, key, value string
		deny             bool
	}{
		{"email", "host", " CAPTURE.invalid.:465 ", true},
		{"webhook", "url", URL, true},
		{"webhook", "url", "https://user@hook.CAPTURE.invalid.:8443/other", true},
		{"webhook", "url", "https://example.org/capture.invalid", false},
		{"email", "host", "notcapture.invalid", false},
	} {
		if err := RejectReservedDestination(tc.kind, map[string]any{tc.key: tc.value}); errors.Is(err, ErrDenied) != tc.deny {
			t.Fatal(tc, err)
		}
	}
}
