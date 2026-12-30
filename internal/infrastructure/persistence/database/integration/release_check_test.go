package integration

import (
	"testing"
	"time"
)

func TestRejectInvalidReleaseReceipts(t *testing.T) {
	const stamp = `{"connection_updated_at":"current","credential_revision":"2"`
	for _, tc := range []struct {
		raw, status string
		age         time.Duration
	}{
		{stamp + "}", "failed", 0}, {stamp + "}", "succeeded", 25 * time.Hour},
		{`{"connection_updated_at":"current","credential_revision":"1"}`, "succeeded", 0},
		{stamp + `,"kind":"development-capture-v1"}`, "succeeded", 0},
		{stamp + `,"configuration_only":true}`, "succeeded", 0},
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
