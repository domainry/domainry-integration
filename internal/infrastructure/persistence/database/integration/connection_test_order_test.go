package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-foundation/requestcontext"
	sdk "github.com/domainry/domainry-integration-sdk"
	model "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

type orderedTestProvider struct {
	providerAccountRouteTestProvider
	calls chan chan bool
}

func (p *orderedTestProvider) TestConnection(ctx context.Context, _ connector.TestConnectionRequest) (connector.TestConnectionResult, error) {
	reply := make(chan bool, 1)
	select {
	case p.calls <- reply:
	case <-ctx.Done():
		return connector.TestConnectionResult{}, ctx.Err()
	}
	select {
	case connected := <-reply:
		details := fmt.Sprintf(`{"provider_account":{"subject":%q,"routes":[{"kind":"email","value":"person@example.test"}]}}`, requestcontext.RequestID(ctx))
		return connector.TestConnectionResult{Connected: connected, Details: json.RawMessage(details)}, nil
	case <-ctx.Done():
		return connector.TestConnectionResult{}, ctx.Err()
	}
}

func TestReleaseUsesLatestStartedConnectionTest(t *testing.T) {
	for _, tc := range []struct {
		name    string
		firstOK bool
		retryOK bool
		want    string
	}{
		{"late success cannot authorize a failed retry", true, false, "probe_failed"},
		{"late failure cannot invalidate a successful retry", false, true, "ready"},
		{"late success cannot replace a newer account route", true, true, "ready"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, dialect := webPushTestDatabase(t, "probe-order")
			provider := &orderedTestProvider{calls: make(chan chan bool)}
			delivery := NewDeliveryStore(db, dialect, deliveryTestProviders{provider}, emptyDeliveryTestSecrets{})
			store := NewManagementStore(db, dialect, nil, delivery)
			ops := NewOperationsStore(db, dialect, delivery, nil, newTestDefinitionStore())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if _, err := store.UpsertConnection(ctx, "tenant-a", "mail", "admin", sdk.ConnectionInput{ConnectorKey: "mail", ProviderKey: "route_probe", Status: "active"}); err != nil {
				t.Fatal(err)
			}
			start := func(id string) func(bool) string {
				t.Helper()
				type outcome struct {
					result sdk.ConnectionTestResult
					err    error
				}
				done := make(chan outcome, 1)
				go func() {
					result, err := store.TestConnection(requestcontext.WithRequestID(ctx, id), "tenant-a", "mail", sdk.ConnectionTestRequest{})
					done <- outcome{result, err}
				}()
				var answer chan bool
				select {
				case answer = <-provider.calls:
				case got := <-done:
					t.Fatalf("probe ended before reaching provider: %v", got.err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				return func(ok bool) string {
					t.Helper()
					answer <- ok
					got := <-done
					if got.err != nil || (got.result.Receipt.Status == sdk.DeliveryStatusSucceeded) != ok {
						t.Fatalf("probe status = %q, err = %v", got.result.Receipt.Status, got.err)
					}
					return got.result.Receipt.MessageID
				}
			}
			check := func(want string) {
				t.Helper()
				if got := store.ReleaseCheck(ctx, "tenant-a", "mail", "mail", "route_probe", nil); got != want {
					t.Errorf("release check = %q, want %q", got, want)
				}
			}
			baseline := start("baseline")
			baseline(true)
			check("ready")
			first := start("first")
			check("probe_incomplete")
			pending, err := ops.ListInvocations(ctx, model.InvocationQuery{TenantID: "tenant-a", ConnectionKey: "mail", Operation: connectionTestOperation, Limit: 1})
			if err != nil || len(pending) != 1 || pending[0].Status != "running" || pending[0].Metadata["credential_revision"] != nil {
				t.Fatalf("pending receipt was missing or exposed its revision: %v", err)
			}
			retry := start("retry")
			latest := retry(tc.retryOK)
			check(tc.want)
			older := first(tc.firstOK)
			check(tc.want)
			rows, err := ops.ListInvocations(ctx, model.InvocationQuery{TenantID: "tenant-a", ConnectionKey: "mail", Operation: connectionTestOperation})
			if err != nil || len(rows) != 3 || rows[0].InvocationID != latest || rows[1].InvocationID != older || pending[0].InvocationID != older {
				t.Errorf("history lost request order, rows = %d, err = %v", len(rows), err)
			}
			wantSubject := "baseline"
			if tc.retryOK {
				wantSubject = "retry"
			}
			var subject string
			if err := db.QueryRowContext(ctx, "SELECT subject_hash FROM _integration_provider_account_routes WHERE tenant_id=? AND connection_key=?", "tenant-a", "mail").Scan(&subject); err != nil || subject != providerAccountSubjectHash("route_probe", wantSubject) {
				t.Fatalf("late result replaced the current account route: %v", err)
			}
		})
	}
}

func TestInterruptedConnectionTestRequiresRetryAndFinalReceiptsAreImmutable(t *testing.T) {
	db, dialect := webPushTestDatabase(t, "probe-interrupted")
	provider := &connectionTestReceiptProvider{}
	delivery := NewDeliveryStore(db, dialect, deliveryTestProviders{provider}, emptyDeliveryTestSecrets{})
	store := NewManagementStore(db, dialect, nil, delivery)
	ctx := t.Context()
	connection, err := store.UpsertConnection(ctx, "tenant-a", "mail", "admin", sdk.ConnectionInput{ConnectorKey: "mail", ProviderKey: "route_probe", Status: "active"})
	if err != nil {
		t.Fatal(err)
	}
	revision, err := store.probeRevision(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}
	check := func(want string) {
		t.Helper()
		if got := store.ReleaseCheck(ctx, "tenant-a", "mail", "mail", "route_probe", nil); got != want {
			t.Fatalf("release = %q, want %q", got, want)
		}
	}
	// Simulate losing the process after admission, before recording a result.
	attempt := connectionTestAttempt{connection: connection, id: "interrupted", started: time.Now(), revision: revision}
	if err := store.beginConnectionTest(ctx, attempt); err != nil {
		t.Fatal(err)
	}
	store = NewManagementStore(db, dialect, nil, delivery)
	check("probe_incomplete")
	provider.details = []byte(`{"partial":true}`)
	attempt.started = time.Now()
	failed, err := store.TestConnection(ctx, "tenant-a", "mail", sdk.ConnectionTestRequest{})
	if err != nil || failed.Receipt.Status != sdk.DeliveryStatusFailed {
		t.Fatalf("unexpected retry result: %v %v", failed.Receipt.Status, err)
	}
	check("probe_failed")
	failed.Receipt.Status, failed.Response = sdk.DeliveryStatusSucceeded, nil
	attempt.id = failed.Receipt.MessageID
	if err := store.finishConnectionTest(ctx, attempt, failed, nil); err == nil {
		t.Fatal("completed probe was overwritten")
	}
	check("probe_failed")
	provider.details = nil
	if _, err := store.TestConnection(ctx, "tenant-a", "mail", sdk.ConnectionTestRequest{}); err != nil {
		t.Fatal(err)
	}
	check("ready")
}
