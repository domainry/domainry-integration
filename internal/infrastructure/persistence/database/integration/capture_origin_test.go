package integration

import (
	"encoding/json"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
	"github.com/domainry/domainry-integration/internal/infrastructure/connectortransport/capture"
	"strings"
	"testing"
	"time"
)

func TestCaptureInvocationOrigin(t *testing.T) {
	id := "op_" + strings.Repeat("a", 32)
	req := model.ProviderCallRequest{Source: model.InvocationSource{ExecutionID: id, ObjectKey: "private-object", RecordID: "private-record"}, ActorID: "private-actor", Payload: json.RawMessage(`{"execution_id":"private-spoof"}`)}
	scope := &capture.Scope{Operation: "list_orders", Observed: true}
	meta := captureInvocationMetadata(scope, req)
	data, _ := json.Marshal(meta)
	if !strings.Contains(string(data), id) || strings.Contains(string(data), "private-") {
		t.Fatal(string(data))
	}
	if capture.ProjectEvidence(meta, time.Now())["source"] != nil {
		t.Fatal("expired source visible")
	}
	for _, op := range []string{"test_connection", "send_security_email"} {
		scope.Operation = op
		if captureInvocationMetadata(scope, req)["source"] != nil {
			t.Fatal(op)
		}
	}
	scope.Operation = "list_orders"
	req.PersistenceMode = model.ProviderCallPersistenceSensitive
	if captureInvocationMetadata(scope, req)["source"] != nil {
		t.Fatal("sensitive source visible")
	}
	req.PersistenceMode = ""
	req.Source.ExecutionID = "op_private-spoof"
	if captureInvocationMetadata(scope, req)["source"] != nil {
		t.Fatal("invalid ID visible")
	}
}
