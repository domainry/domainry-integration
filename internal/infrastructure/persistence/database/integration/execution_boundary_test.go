package integration

import (
	"testing"

	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
)

func TestExecutionBoundarySurvivesReopen(t *testing.T) {
	for _, mode := range []string{"standard", "capture"} {
		t.Run(mode, func(t *testing.T) {
			db, d := webPushTestDatabase(t, "boundary")
			targets := map[string]string{"mail": "email/smtp"}
			original, err := capture.NewPolicy("tenant-a", targets)
			if err != nil {
				t.Fatal(err)
			}
			var first, changed *capture.Policy
			if mode == "capture" {
				first = original
			} else {
				changed = original
			}
			for range 2 {
				if err := PinExecutionBoundary(t.Context(), db, d, "runtime", first); err != nil {
					t.Fatal(err)
				}
			}
			targets["other"] = "webhook/http"
			different, _ := capture.NewPolicy("tenant-a", targets)
			otherTenant, _ := capture.NewPolicy("tenant-b", targets)
			for _, p := range []*capture.Policy{changed, different, otherTenant} {
				if err := PinExecutionBoundary(t.Context(), db, d, "runtime", p); err == nil {
					t.Fatal("accepted boundary change")
				}
			}
			if err := PinExecutionBoundary(t.Context(), db, d, "other", first); err == nil {
				t.Fatal("accepted another deployment")
			}
			if err := PinExecutionBoundary(t.Context(), db, d, "runtime", first); err != nil {
				t.Fatal(err)
			}
		})
	}
}
