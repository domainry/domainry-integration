// Package capture supplies a development-only transport. It deliberately has
// no client, dialer, or fallback transport. The host owns all target choices.
package capture

import (
	"context"
	"errors"
	"net/mail"
	"strings"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
)

const (
	ExpiredMetadata = `{"kind":"development-capture-v1","expired":true}`
	Host            = "capture.invalid"
	URL             = "https://capture.invalid/outbound"
)

var ErrDenied = errors.New("development capture destination or scope denied")

// A Scope is created by Integration per invocation, never by parsing headers.
// Only summary counts can cross the transport boundary.
type Scope struct {
	Scenario   *Scenario
	kind       string
	expiresAt  time.Time
	Operation  string
	Bytes      int
	Recipients int
	Observed   bool
}
type scopeKey struct{}

func (p *Policy) Begin(ctx context.Context, tenant, key, kind, provider, operation, id string) (context.Context, *Scope, error) {
	ok, err := p.Check(tenant, key, kind, provider)
	if !ok || err != nil || provider == "" || operation == "" || strings.TrimSpace(id) == "" {
		return ctx, nil, ErrDenied
	}
	s := &Scope{kind: kind, expiresAt: time.Now().UTC().Add(24 * time.Hour).Truncate(time.Second), Operation: operation}
	if p.Offline() {
		s.Scenario = &Scenario{Tenant: tenant, Connection: key, Command: id}
	}
	return context.WithValue(ctx, scopeKey{}, s), s, nil
}

// A provider that skipped transport cannot provide capture evidence.
func (s *Scope) Verify(err error) error {
	if s != nil && !s.Observed && err == nil {
		return ErrDenied
	}
	return err
}

type Transport struct{ HTTPStatus int }

func (Transport) ExecuteSQL(context.Context, connector.SQLRequest) (connector.SQLResult, error) {
	return connector.SQLResult{}, ErrDenied
}
func (t Transport) RoundTripHTTP(ctx context.Context, r connector.HTTPRequest) (connector.HTTPResponse, error) {
	if err := ctx.Err(); err != nil {
		return connector.HTTPResponse{}, err
	}
	s, _ := ctx.Value(scopeKey{}).(*Scope)
	if s == nil || s.kind != "webhook" || s.Observed || r.URL != URL || len(r.SecretHeaders) != 0 || len(r.SecretQuery) != 0 || (s.Operation != "send" && s.Operation != "test_connection") {
		return connector.HTTPResponse{}, ErrDenied
	}
	code := t.HTTPStatus
	if code == 0 {
		code = 204
	}
	if code != 204 && code != 429 && code != 503 {
		return connector.HTTPResponse{}, ErrDenied
	}
	s.Observed = true
	s.Bytes = len(r.Body)
	return connector.HTTPResponse{StatusCode: code}, nil
}

func (Transport) SendSMTP(ctx context.Context, r connector.SMTPRequest) (connector.SMTPResult, error) {
	if err := ctx.Err(); err != nil {
		return connector.SMTPResult{}, err
	}
	s, _ := ctx.Value(scopeKey{}).(*Scope)
	if s == nil || s.kind != "email" || s.Observed || r.Host != Host || r.Username != "" || r.SecretPassword != "" || r.ProbeOnly != (s.Operation == "test_connection") {
		return connector.SMTPResult{}, ErrDenied
	}
	switch s.Operation {
	case "test_connection":
		s.Observed = true
		return connector.SMTPResult{Connected: true}, nil
	case "send_security_email":
		// Never acknowledge real onboarding or recovery mail in a test deployment.
		if len(r.Recipients) != 1 {
			return connector.SMTPResult{}, ErrDenied
		}
		address, err := mail.ParseAddress(r.Recipients[0])
		if err != nil || !strings.HasSuffix(address.Address, "@example.invalid") {
			return connector.SMTPResult{}, ErrDenied
		}
	case "send_email", "send_file_email":
		s.Bytes = len(r.Message)
		s.Recipients = len(r.Recipients)
	default:
		return connector.SMTPResult{}, ErrDenied
	}
	s.Observed = true
	return connector.SMTPResult{Connected: true, Accepted: true}, nil
}

func (p *Policy) TenantID() string    { return p.tenant }
func (s *Scope) ExpiresAt() time.Time { return s.expiresAt }

func (s *Scope) Metadata() map[string]any {
	evidence := map[string]any{"kind": "development-capture-v1", "expires_at": s.expiresAt.Format(time.RFC3339), "observed": s.Observed, "probe": s.Operation == "test_connection"}
	if s.Observed && s.Operation != "send_security_email" && s.Operation != "test_connection" {
		evidence["bytes"] = s.Bytes
		evidence["recipients"] = s.Recipients
		evidence["attachment"] = s.Operation == "send_file_email"
	}
	return evidence
}

func (s *Scope) Reference(err error) string {
	if err != nil || !s.Observed {
		return "capture:failed"
	}
	if s.Operation == "test_connection" {
		return "capture:probe"
	}
	return "capture:accepted"
}

// Preserve the idempotency receipt after the preview window closes. Never
// reinterpret an expired capture as a successful external delivery.
func ProjectEvidence(metadata map[string]any, now time.Time) map[string]any {
	if metadata["kind"] != "development-capture-v1" || (metadata["probe"] == true && metadata["expires_at"] == nil) {
		return metadata
	}
	raw, _ := metadata["expires_at"].(string)
	expires, err := time.Parse(time.RFC3339, raw)
	if err == nil && now.Before(expires) {
		return metadata
	}
	return map[string]any{"kind": "development-capture-v1", "expired": true}
}
