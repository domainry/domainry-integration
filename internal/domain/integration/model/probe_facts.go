package integrationmodel

import "encoding/json"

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

func ReadProbeFacts(raw json.RawMessage) ProbeFacts {
	var fields map[string]any
	if json.Unmarshal(raw, &fields) != nil {
		return ProbeFacts{}
	}
	flag := func(key string) *bool {
		if value, ok := fields[key].(bool); ok {
			return &value
		}
		return nil
	}
	facts := ProbeFacts{Connected: flag("connected"), LiveMode: flag("livemode"), ExternalVerified: flag("external_verified")}
	facts.Capture = fields["capture"] == true
	if fields["provider_status"] == "configured" {
		facts.ProviderStatus = "configured"
	}
	facts.PriceChecked = fields["price_checked"] == true
	facts.WebhookChecked = fields["webhook_checked"] == true
	if reason, ok := fields["check_failure"].(string); ok && reason != "" {
		switch reason {
		case "environment", "price_access", "price_mismatch", "webhook_access", "webhook_mismatch", "webhook_events":
			facts.CheckFailure = reason
		default:
			facts.CheckFailure = "unknown"
		}
	}
	return facts
}

func (p ProbeFacts) ConfigurationOnly() bool {
	return p.ProviderStatus == "configured" || (p.ExternalVerified != nil && !*p.ExternalVerified && !p.Capture)
}
