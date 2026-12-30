package integration

import (
	connector "github.com/domainry/domainry-connector-sdk"
	"testing"
)

func TestDevelopmentInboundCarriesSortedProjectedFields(t *testing.T) {
	inbound := developmentInbound(connector.DevelopmentTarget{
		Tenant: "tenant-a", Connection: "tally", Object: "order", Record: "order-1", Label: "Demo",
		Fields: map[string]any{"title": "Order 1", "amount": int64(317)},
	})
	answers, ok := inbound["answers"].([]map[string]any)
	if !ok || len(answers) != 2 {
		t.Fatalf("answers = %#v", inbound["answers"])
	}
	if answers[0]["key"] != "amount" || answers[0]["value"] != int64(317) || answers[1]["key"] != "title" {
		t.Fatalf("answers = %#v", answers)
	}
	if inbound["reference"] == "" || inbound["text"] != "Demo" {
		t.Fatalf("inbound = %#v", inbound)
	}
}
