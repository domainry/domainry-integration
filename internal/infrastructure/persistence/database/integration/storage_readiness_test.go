package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-connectors/providers/file_storage/s3"
	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

func TestStorageEvidenceScopeAndAge(t *testing.T) {
	now := time.Unix(2000000000, 0)
	target := storageTarget{Updated: "time", Credential: "revision", Provider: "provider", Contract: "contract"}
	raw, err := json.Marshal(map[string]storageEvidence{storageEvidenceKey: {Target: target}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		status, metadata string
		age              time.Duration
		want             string
	}{
		{"succeeded", string(raw), 24 * time.Hour, "ready"},
		{"succeeded", string(raw), 24*time.Hour + time.Millisecond, "storage_required_get_text"},
		{"succeeded", string(raw), -time.Millisecond, "storage_required_get_text"},
		{"succeeded", "{}", 0, "storage_required_get_text"},
		{"succeeded", "{", 0, "storage_required_get_text"},
		{"running", "{}", 0, "storage_pending_get_text"},
		{"failed", string(raw), 0, "storage_failed_get_text"},
	} {
		call := storedInvocation{status: tc.status, metadata: tc.metadata, updatedAt: now.Add(-tc.age).UnixMilli()}
		if got := target.readiness("get_text", call, now); got != tc.want {
			t.Fatalf("%s at age %s: got %s, want %s", tc.status, tc.age, got, tc.want)
		}
	}
	for _, field := range []string{"Updated", "Credential", "Provider", "Contract"} {
		other := target
		switch field {
		case "Updated":
			other.Updated = "later"
		case "Credential":
			other.Credential = "rotated"
		case "Provider":
			other.Provider = "new"
		case "Contract":
			other.Contract = "new"
		}
		if other.readiness("put_text", storedInvocation{status: "succeeded", metadata: string(raw), updatedAt: now.UnixMilli()}, now) != "storage_required_put_text" {
			t.Fatal("accepted stale", field)
		}
	}
}

type delayedStorage struct {
	connector.Transport
	started chan chan int
}

func (s delayedStorage) RoundTripHTTP(ctx context.Context, r connector.HTTPRequest) (connector.HTTPResponse, error) {
	if r.Method == http.MethodHead {
		return connector.HTTPResponse{StatusCode: 200}, nil
	}
	reply := make(chan int, 1)
	select {
	case s.started <- reply:
	case <-ctx.Done():
		return connector.HTTPResponse{}, ctx.Err()
	}
	select {
	case code := <-reply:
		return connector.HTTPResponse{StatusCode: code}, nil
	case <-ctx.Done():
		return connector.HTTPResponse{}, ctx.Err()
	}
}

func TestStorageReleaseFollowsCurrentOperation(t *testing.T) {
	db, d := webPushTestDatabase(t, "storage-release")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tr := delayedStorage{started: make(chan chan int)}
	adapter, err := s3.New(tr)
	if err != nil {
		t.Fatal(err)
	}
	cipher := &refreshTestCipher{}
	delivery := NewDeliveryStore(db, d, deliveryTestProviders{adapter}, NewSecretResolver(db, d, cipher))
	store := NewManagementStore(db, d, cipher, delivery)
	ops := NewOperationsStore(db, d, delivery, nil, newTestDefinitionStore())
	save := func(tenant, key, value string) {
		t.Helper()
		if _, err := store.UpsertSecret(ctx, tenant, key, "admin", sdk.SecretInput{Kind: "token", Value: value}); err != nil {
			t.Fatal(err)
		}
	}
	probe := func(tenant string) {
		t.Helper()
		if _, err := store.TestConnection(ctx, tenant, "receipts", sdk.ConnectionTestRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tenant := range []string{"one", "two"} {
		save(tenant, "access", "test-access")
		save(tenant, "signing", "test-signing")
		_, err := store.UpsertConnection(ctx, tenant, "receipts", "admin", sdk.ConnectionInput{
			ConnectorKey: "file_storage", ProviderKey: "s3", Status: "active",
			Config:     map[string]any{"bucket": "receipts", "region": "us-east-1"},
			SecretRefs: map[string]string{"access_key_id": "secret:access", "secret_access_key": "secret:signing"},
		})
		if err != nil {
			t.Fatal(err)
		}
		probe(tenant)
	}
	check := func(tenant, want string, requirements ...string) {
		t.Helper()
		if got := store.ReleaseCheck(ctx, tenant, "receipts", "file_storage", "s3", requirements); got != want {
			t.Fatalf("%s %v = %s, want %s", tenant, requirements, got, want)
		}
	}
	start := func(id string) func(int) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			_, err := ops.Call(ctx, model.ProviderCallRequest{RequestID: id, TenantID: "one", ConnectorKey: "file_storage", ConnectionKey: "receipts", Operation: "put_text", Payload: json.RawMessage(`{"path":"a.txt","content":"ok"}`)})
			done <- err
		}()
		select {
		case err := <-done:
			t.Fatalf("call returned before storage: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case reply := <-tr.started:
			return func(status int) {
				t.Helper()
				reply <- status
				if err := <-done; (err == nil) != (status == 200) {
					t.Fatalf("storage returned %d: %v", status, err)
				}
			}
		}
		return nil
	}
	const head, write = "probe:bucket", "storage:put_text"
	check("one", "invalid_requirement", write)
	check("one", "invalid_requirement", head, "storage:test_connection")
	check("one", "storage_required_put_text", head, write)
	old := start("old")
	check("one", "storage_pending_put_text", head, write)
	start("denied")(403)
	old(200)
	check("one", "storage_denied_put_text", head, write)
	start("ok")(200)
	check("one", "ready", head, write)
	check("two", "storage_required_put_text", head, write)
	check("one", "storage_required_get_text", head, "storage:get_text")
	check("one", "storage_required_delete", head, "storage:delete")
	old = start("inflight")
	save("one", "signing", "rotated")
	probe("one")
	old(200)
	check("one", "storage_required_put_text", head, write)
	start("new")(200)
	check("one", "ready", head, write)
}
