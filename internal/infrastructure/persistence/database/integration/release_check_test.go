package integration

import (
	"database/sql"
	"testing"
	"time"
)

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
