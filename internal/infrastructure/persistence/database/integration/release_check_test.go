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
