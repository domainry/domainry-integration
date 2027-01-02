package integrationmodel

import (
	"bytes"
	"encoding/json"
	"io"
)

// ProbeFacts is the allowlist shared by management responses and history.
// Arbitrary provider details can contain account identifiers or credentials.
type ProbeFacts struct {
	PriceChecked     bool   `json:"price_checked,omitempty"`
	WebhookChecked   bool   `json:"webhook_checked,omitempty"`
	CheckFailure     string `json:"check_failure,omitempty"`
	Connected        *bool  `json:"connected,omitempty"`
	LiveMode         *bool  `json:"livemode,omitempty"`
	Capture          bool   `json:"capture,omitempty"`
	ExternalVerified *bool  `json:"external_verified,omitempty"`
	ProviderStatus   string `json:"provider_status,omitempty"`
}

// Do not let a duplicate field silently replace a negative assertion.
// Details are optional, and only top-level facts are authoritative.
func probeFields(raw json.RawMessage) (map[string]any, bool) {
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, true
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, false
	}
	fields := make(map[string]any)
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return nil, false
		}
		if _, duplicate := fields[key]; duplicate {
			return nil, false
		}
		var value any
		if err := decoder.Decode(&value); err != nil {
			return nil, false
		}
		fields[key] = value
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') {
		return nil, false
	}
	_, err := decoder.Token()
	return fields, err == io.EOF
}

func ReadProbeFacts(raw json.RawMessage) ProbeFacts {
	fields, ok := probeFields(raw)
	if !ok {
		return ProbeFacts{CheckFailure: "invalid_response"}
	}
	var facts ProbeFacts
	flag := func(key string) *bool {
		raw, present := fields[key]
		if !present {
			return nil
		}
		value, valid := raw.(bool)
		if !valid {
			facts.CheckFailure = "invalid_response"
			return nil
		}
		return &value
	}
	enabled := func(key string) bool {
		value := flag(key)
		return value != nil && *value
	}
	label := func(key string) string {
		raw, present := fields[key]
		value, valid := raw.(string)
		if present && !valid {
			facts.CheckFailure = "invalid_response"
		}
		return value
	}
	facts.Connected, facts.LiveMode, facts.ExternalVerified = flag("connected"), flag("livemode"), flag("external_verified")
	facts.Capture = enabled("capture")
	facts.PriceChecked = enabled("price_checked")
	facts.WebhookChecked = enabled("webhook_checked")
	if label("provider_status") == "configured" || enabled("configuration_only") {
		facts.ProviderStatus = "configured"
	}
	if enabled("partial") {
		facts.CheckFailure = "partial"
	}
	if reason := label("check_failure"); reason != "" {
		switch reason {
		case "environment", "price_access", "price_mismatch", "webhook_access", "webhook_mismatch", "webhook_events", "partial", "invalid_response":
			facts.CheckFailure = reason
		default:
			facts.CheckFailure = "unknown"
		}
	}
	return facts
}

func (p ProbeFacts) Failed() bool {
	return p.CheckFailure != "" || (p.Connected != nil && !*p.Connected)
}

// VerifiedByTester applies only after the SDK tester returned Connected.
func (p ProbeFacts) VerifiedByTester() bool {
	return !p.Failed() && !p.ConfigurationOnly() && !p.Capture
}

func (p ProbeFacts) ConfigurationOnly() bool {
	return p.ProviderStatus == "configured" || (p.ExternalVerified != nil && !*p.ExternalVerified && !p.Capture)
}
