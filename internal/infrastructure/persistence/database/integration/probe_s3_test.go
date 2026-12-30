package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-connectors/providers/file_storage/s3"
	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

type bucketProbe struct {
	connector.Transport
	t      *testing.T
	calls  int
	status int
}

func (tr *bucketProbe) RoundTripHTTP(_ context.Context, r connector.HTTPRequest) (connector.HTTPResponse, error) {
	tr.calls++
	if r.Method != "HEAD" || r.URL != "https://s3.amazonaws.com/private-bucket" || len(r.Body) != 0 || len(r.SecretHeaders["Authorization"]) != 1 {
		tr.t.Fatal("unexpected bucket probe")
	}
	return connector.HTTPResponse{StatusCode: tr.status}, nil
}

func TestBoundBucketProbe(t *testing.T) {
	db, d := webPushTestDatabase(t, "bucket-probe")
	tr := &bucketProbe{t: t, status: 200}
	adapter, err := s3.New(tr)
	if err != nil {
		t.Fatal(err)
	}
	cipher := &refreshTestCipher{}
	delivery := NewDeliveryStore(db, d, deliveryTestProviders{adapter}, NewSecretResolver(db, d, cipher))
	management := NewManagementStore(db, d, cipher, delivery)
	refs := map[string]string{"access_key_id": "secret:access", "secret_access_key": "secret:key"}
	for _, key := range []string{"access", "key"} {
		if _, err := management.UpsertSecret(t.Context(), "tenant-a", key, "admin", sdk.SecretInput{Kind: "token", Value: "private-" + key}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := management.UpsertConnection(t.Context(), "tenant-a", "files", "admin", sdk.ConnectionInput{ConnectorKey: "file_storage", ProviderKey: "s3", Config: map[string]any{"bucket": "private-bucket"}, SecretRefs: refs}); err != nil {
		t.Fatal(err)
	}
	probe := func() (sdk.ConnectionTestResult, error) {
		return management.TestConnection(t.Context(), "tenant-a", "files", sdk.ConnectionTestRequest{})
	}
	result, err := probe()
	if err != nil || result.Receipt.ResultRef != "resource:bucket" || tr.calls != 1 {
		t.Fatal("bucket HEAD", result.Receipt, err)
	}
	tr.status = 403
	denied, err := probe()
	if err == nil || denied.Receipt.Status != "failed" || denied.Receipt.ResultRef != "" || tr.calls != 2 {
		t.Fatal("bucket denial", denied.Receipt, err)
	}
	ops := NewOperationsStore(db, d, delivery, nil, newTestDefinitionStore())
	rows, err := ops.ListInvocations(t.Context(), model.InvocationQuery{TenantID: "tenant-a", Operation: connectionTestOperation})
	if err != nil || len(rows) != 2 || rows[1].Metadata["resource_check"] != "resource:bucket" || rows[0].Metadata["resource_check"] != nil {
		t.Fatal("bucket history", err)
	}
	data, err := json.Marshal(rows)
	if err != nil || strings.Contains(string(data), "private-") {
		t.Fatal("bucket or credentials in history")
	}
}
