package integration

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	integrationsdk "github.com/domainry/domainry-integration-sdk"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
)

func accountScope(ctx context.Context, user string, unrestricted bool) context.Context {
	return integrationmodel.WithAccessScope(ctx, integrationmodel.AccessScope{
		TenantID: "tenant-a", PermissionKey: "integration.connection_accounts.test", ActorID: user,
		Unrestricted: unrestricted, AllowedUserIDs: func() []string {
			if unrestricted {
				return nil
			}
			return []string{user}
		}(),
	})
}

func TestConnectionAccountBackgroundProjectionIsOwnerScopedAndSecretFree(t *testing.T) {
	store, _ := setupConnectionAccountStore(t)
	createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	createAccountConnection(t, store, "personal-b", "token-b", "user-b", integrationsdk.ConnectionAccountScopePersonal)
	now := time.Now().UTC().UnixMilli()
	for _, connectionKey := range []string{"personal-a", "personal-b"} {
		_, err := store.database.ExecContext(t.Context(), `INSERT INTO _integration_provider_runs (tenant_id,run_kind,run_key,connector_key,provider_key,connection_key,task_key,state_version,operation_key,contract_sha256,payload_json,status,last_error_code,attempt_count,due_at,lease_owner,lease_expires_at,fencing_token,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			"tenant-a", providerRunKindState, "gmail_sync", "crm", "probe", connectionKey, "gmail_sync", 1, "", "", `{"secret":"never expose"}`, "failed", "provider.retryable", 2, now, "worker-secret", int64(0), 0, now, now)
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.database.ExecContext(t.Context(), `INSERT INTO _integration_provider_runs (tenant_id,run_kind,run_key,connector_key,provider_key,connection_key,task_key,state_version,operation_key,contract_sha256,payload_json,status,last_error_code,attempt_count,due_at,lease_owner,lease_expires_at,fencing_token,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"tenant-a", providerRunKindState, "old_sync", "crm", "probe", "personal-a", "old_sync", 1, "", "", `{}`, "cancelled", "", 0, int64(0), "", int64(0), 0, now, now); err != nil {
		t.Fatal(err)
	}
	if _, err := store.database.ExecContext(t.Context(), "UPDATE _integration_provider_runs SET last_success_at=?,progress_json=? WHERE tenant_id=? AND run_kind=? AND connection_key=?", now-60_000, `{"phase":"bootstrap.inbox","unit":"message","completed_units":40,"initialization_complete":false}`, "tenant-a", providerRunKindState, "personal-a"); err != nil {
		t.Fatal(err)
	}
	subject := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-a", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}
	values, err := store.ListConnectionAccounts(accountScope(t.Context(), "user-a", false), subject)
	if err != nil || len(values) != 1 || len(values[0].Background) != 1 {
		t.Fatalf("account background=%#v err=%v", values, err)
	}
	task := values[0].Background[0]
	if task.TaskKey != "gmail_sync" || task.Status != "failed" || task.HealthState != integrationsdk.ConnectionAccountHealthFailing || values[0].HealthState != integrationsdk.ConnectionAccountHealthFailing || task.AttemptCount != 2 || task.LastErrorCode != "provider.retryable" || task.DueAt == "" || task.LastSuccessAt != timestampString(now-60_000) {
		t.Fatalf("task=%#v", task)
	}
	if task.Progress == nil || task.Progress.Phase != "bootstrap.inbox" || task.Progress.Unit != "message" || task.Progress.CompletedUnits != 40 || task.Progress.InitializationComplete {
		t.Fatalf("task progress=%#v", task.Progress)
	}
	value, err := store.GetConnectionAccount(accountScope(t.Context(), "user-a", false), subject, "personal-a")
	if err != nil || !reflect.DeepEqual(value.Background, values[0].Background) {
		t.Fatalf("get background=%#v err=%v", value.Background, err)
	}
	if _, err = store.GetConnectionAccount(accountScope(t.Context(), "user-a", false), subject, "personal-b"); !errors.Is(err, errConnectionAccountNotFound) {
		t.Fatalf("foreign account was visible: %v", err)
	}
	raw, _ := json.Marshal(values)
	for _, forbidden := range []string{"never expose", "worker-secret", "payload_json", "progress_json", "lease_owner", "personal-b"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("background projection leaked %q: %s", forbidden, raw)
		}
	}
	plan, err := store.database.QueryContext(t.Context(), `EXPLAIN QUERY PLAN SELECT task_key,status,attempt_count,due_at,last_error_code,updated_at FROM _integration_provider_runs WHERE tenant_id=? AND run_kind=? AND connection_key=? ORDER BY task_key`, "tenant-a", providerRunKindState, "personal-a")
	if err != nil {
		t.Fatal(err)
	}
	defer plan.Close()
	indexed := false
	for plan.Next() {
		var id, parent, unused int
		var detail string
		if err = plan.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(detail, "SEARCH _integration_provider_runs USING INDEX") && strings.Contains(detail, "tenant_id=? AND run_kind=? AND connection_key=?") {
			indexed = true
		}
	}
	if err = plan.Err(); err != nil {
		t.Fatal(err)
	}
	if !indexed {
		t.Fatal("account background lookup did not use the per-connection provider-run index")
	}
	if err = plan.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestConnectionAccountBackgroundRetryWakesOnlyOwnedFailedRun(t *testing.T) {
	store, _ := setupConnectionAccountStore(t)
	personalA := createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	createAccountConnection(t, store, "personal-b", "token-b", "user-b", integrationsdk.ConnectionAccountScopePersonal)
	now := time.Now().UTC().UnixMilli()
	previousSuccess := now - 3_600_000
	for _, item := range []struct{ connection, status string }{{"personal-a", "failed"}, {"personal-b", "dead_letter"}} {
		_, err := store.database.ExecContext(t.Context(), `INSERT INTO _integration_provider_runs (tenant_id,run_kind,run_key,connector_key,provider_key,connection_key,task_key,state_version,operation_key,contract_sha256,payload_json,status,last_error_code,attempt_count,due_at,last_success_at,lease_owner,lease_expires_at,fencing_token,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			"tenant-a", providerRunKindState, "gmail_sync", "crm", "probe", item.connection, "gmail_sync", 1, "", "", `{}`, item.status, "provider.failed", 2, now, previousSuccess, "", int64(0), 0, now, now)
		if err != nil {
			t.Fatal(err)
		}
	}
	subjectA := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-a", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}
	contextA := accountScope(t.Context(), "user-a", false)
	revision := timestampString(now)
	request := integrationsdk.ConnectionAccountBackgroundRetryRequest{ExpectedUpdatedAt: revision}
	if _, err := store.RetryConnectionAccountBackgroundTask(contextA, subjectA, "personal-b", "gmail_sync", request); !errors.Is(err, errConnectionAccountNotFound) {
		t.Fatalf("foreign run retry was not denied: %v", err)
	}
	if _, err := store.RetryConnectionAccountBackgroundTask(contextA, subjectA, "personal-a", "other_task", request); !errors.Is(err, errConnectionAccountBackgroundNotRetryable) {
		t.Fatalf("unknown run retry was not denied: %v", err)
	}
	task, err := store.RetryConnectionAccountBackgroundTask(contextA, subjectA, "personal-a", "gmail_sync", request)
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "ready" || task.HealthState != integrationsdk.ConnectionAccountHealthFailing || task.AttemptCount != 0 || task.LastErrorCode != "provider.failed" || task.LastSuccessAt != timestampString(previousSuccess) || task.UpdatedAt == revision {
		t.Fatalf("retry projection=%#v", task)
	}
	var status string
	var wakeSequence int64
	var lastSuccessAt int64
	var dueAt int64
	if err := store.database.QueryRowContext(t.Context(), "SELECT status,wake_sequence,last_success_at,due_at FROM _integration_provider_runs WHERE tenant_id=? AND run_kind=? AND connection_key=? AND task_key=?", "tenant-a", providerRunKindState, "personal-a", "gmail_sync").Scan(&status, &wakeSequence, &lastSuccessAt, &dueAt); err != nil {
		t.Fatal(err)
	}
	if status != "ready" || wakeSequence != 1 || lastSuccessAt != previousSuccess || dueAt < now {
		t.Fatalf("retry persisted status=%q wake=%d success=%d due=%d", status, wakeSequence, lastSuccessAt, dueAt)
	}
	if _, err := store.RetryConnectionAccountBackgroundTask(contextA, subjectA, "personal-a", "gmail_sync", request); !errors.Is(err, errConnectionAccountBackgroundNotRetryable) {
		t.Fatalf("stale replay was not rejected: %v", err)
	}
	if _, err := store.RevokeConnectionAccount(contextA, subjectA, "personal-a", personalA.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RetryConnectionAccountBackgroundTask(contextA, subjectA, "personal-a", "gmail_sync", integrationsdk.ConnectionAccountBackgroundRetryRequest{ExpectedUpdatedAt: task.UpdatedAt}); !errors.Is(err, errConnectionAccountBackgroundNotRetryable) {
		t.Fatalf("revoked account retried a task: %v", err)
	}
	subjectB := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-b", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}
	if task, err := store.RetryConnectionAccountBackgroundTask(accountScope(t.Context(), "user-b", false), subjectB, "personal-b", "gmail_sync", request); err != nil || task.Status != "ready" {
		t.Fatalf("owned dead letter retry=%#v err=%v", task, err)
	}
}

func setupConnectionAccountStore(t testing.TB) (*ManagementStore, *SecretResolver) {
	t.Helper()
	database, dialect := webPushTestDatabase(t, "connection-accounts")
	provider := &refreshResultProvider{succeed: true}
	resolver := NewSecretResolver(database, dialect, &refreshTestCipher{})
	delivery := NewDeliveryStore(database, dialect, deliveryTestProviders{provider}, resolver)
	return NewManagementStore(database, dialect, &refreshTestCipher{}, delivery), resolver
}

func createAccountConnection(t testing.TB, store *ManagementStore, key, secret, owner string, scope integrationsdk.ConnectionAccountScope) integrationsdk.ConnectionAccount {
	t.Helper()
	admin := accountScope(t.Context(), "admin", true)
	if _, err := store.UpsertSecret(admin, "tenant-a", secret, "ignored", integrationsdk.SecretInput{Kind: "token", Value: "original-token"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertConnection(admin, "tenant-a", key, "ignored", integrationsdk.ConnectionInput{ConnectorKey: "crm", ProviderKey: "probe", Name: key, Status: "active", SecretRefs: map[string]string{"token": "secret:" + secret}}); err != nil {
		t.Fatal(err)
	}
	value, err := store.RegisterConnectionAccount(admin, "tenant-a", key, "ignored", integrationsdk.ConnectionAccountRegistration{Scope: scope, OwnerUserID: owner})
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func TestConnectionAccountsSeparatePersonalTenantAndLegacyConnections(t *testing.T) {
	store, _ := setupConnectionAccountStore(t)
	personalA := createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	createAccountConnection(t, store, "personal-b", "token-b", "user-b", integrationsdk.ConnectionAccountScopePersonal)
	createAccountConnection(t, store, "tenant", "token-tenant", "", integrationsdk.ConnectionAccountScopeTenant)
	admin := accountScope(t.Context(), "admin", true)
	if _, err := store.UpsertSecret(admin, "tenant-a", "token-legacy", "ignored", integrationsdk.SecretInput{Kind: "token", Value: "original-token"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertConnection(admin, "tenant-a", "legacy", "ignored", integrationsdk.ConnectionInput{ConnectorKey: "crm", ProviderKey: "probe", Status: "active", SecretRefs: map[string]string{"token": "secret:token-legacy"}}); err != nil {
		t.Fatal(err)
	}

	userA := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-a", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}
	values, err := store.ListConnectionAccounts(accountScope(t.Context(), "user-a", false), userA)
	if err != nil || len(values) != 1 || values[0].Key != "personal-a" {
		t.Fatalf("accounts=%#v err=%v", values, err)
	}
	if personalA.OwnerUserID != "user-a" || personalA.Scope != integrationsdk.ConnectionAccountScopePersonal {
		t.Fatalf("personal account=%#v", personalA)
	}
	if _, err = store.GetConnectionAccount(accountScope(t.Context(), "user-a", false), userA, "personal-b"); !errors.Is(err, errConnectionAccountNotFound) {
		t.Fatalf("foreign personal account error=%v", err)
	}
	if _, err = store.GetConnectionAccount(accountScope(t.Context(), "user-b", false), userA, "personal-a"); err == nil {
		t.Fatal("mismatched authorized principal selected an account")
	}
	raw, _ := json.Marshal(values)
	for _, forbidden := range []string{"secret_refs", "config_json", "original-token", "created_by"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("safe account projection leaked %q: %s", forbidden, raw)
		}
	}
}

func TestConnectionAccountRevokeIsVersionedAtomicAndRejectsForeignOwner(t *testing.T) {
	store, resolver := setupConnectionAccountStore(t)
	personal := createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	tenant := createAccountConnection(t, store, "tenant", "token-tenant", "", integrationsdk.ConnectionAccountScopeTenant)
	userA := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-a", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}
	userB := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-b", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}

	if _, err := store.RevokeConnectionAccount(accountScope(t.Context(), "user-b", false), userB, personal.Key, personal.UpdatedAt); !errors.Is(err, errConnectionAccountNotFound) {
		t.Fatalf("foreign revoke error=%v", err)
	}
	if _, err := store.RevokeConnectionAccount(accountScope(t.Context(), "user-a", false), userA, personal.Key, "stale"); !errors.Is(err, errConnectionAccountChanged) {
		t.Fatalf("stale revoke error=%v", err)
	}
	if values, err := resolver.ResolveSecretReferences(t.Context(), "tenant-a", map[string]string{"token": "secret:token-a"}); err != nil || values["token"] != "original-token" {
		t.Fatalf("stale revoke changed material: %#v %v", values, err)
	}
	revoked, err := store.RevokeConnectionAccount(accountScope(t.Context(), "user-a", false), userA, personal.Key, personal.UpdatedAt)
	if err != nil || revoked.Status != "revoked" || revoked.UpdatedAt == personal.UpdatedAt {
		t.Fatalf("revoked=%#v err=%v", revoked, err)
	}
	if _, err = resolver.ResolveSecretReferences(t.Context(), "tenant-a", map[string]string{"token": "secret:token-a"}); err == nil {
		t.Fatal("revoked account credential still resolves")
	}
	if _, err = store.RevokeConnectionAccount(accountScope(t.Context(), "user-a", false), userA, tenant.Key, tenant.UpdatedAt); err == nil {
		t.Fatal("personal scope revoked a tenant account")
	}
	adminSubject := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "admin", Access: integrationsdk.ConnectionAccountAccess{Personal: true, Tenant: true}}
	if value, err := store.RevokeConnectionAccount(accountScope(t.Context(), "admin", true), adminSubject, tenant.Key, tenant.UpdatedAt); err != nil || value.Status != "revoked" {
		t.Fatalf("tenant revoke=%#v err=%v", value, err)
	}
}

func TestConnectionAccountCredentialsCannotBeSharedOrReplacedOutsideManagedMaterial(t *testing.T) {
	store, _ := setupConnectionAccountStore(t)
	createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	admin := accountScope(t.Context(), "admin", true)
	if _, err := store.UpsertConnection(admin, "tenant-a", "personal-b", "ignored", integrationsdk.ConnectionInput{ConnectorKey: "crm", ProviderKey: "probe", Status: "active", SecretRefs: map[string]string{"token": "secret:token-a"}}); err == nil {
		t.Fatal("legacy connection aliased a reserved credential")
	}
	if _, err := store.RegisterConnectionAccount(admin, "tenant-a", "personal-b", "ignored", integrationsdk.ConnectionAccountRegistration{Scope: integrationsdk.ConnectionAccountScopePersonal, OwnerUserID: "user-b"}); err == nil {
		t.Fatal("shared managed credential was assigned to two accounts")
	}
	if _, err := store.connectionAccount(t.Context(), "tenant-a", "personal-b", nil); !errors.Is(err, errConnectionAccountNotFound) {
		t.Fatalf("failed registration left an account row: %v", err)
	}
	if _, err := store.UpsertConnection(admin, "tenant-a", "personal-a", "ignored", integrationsdk.ConnectionInput{ConnectorKey: "crm", ProviderKey: "probe", Status: "active", SecretRefs: map[string]string{"token": "env:TOKEN"}}); err == nil {
		t.Fatal("published account accepted unmanaged credential replacement")
	}
	connection, err := store.GetConnection(admin, "tenant-a", "personal-a")
	if err != nil || connection.SecretRefs["token"] != "secret:token-a" {
		t.Fatalf("failed replacement was not rolled back: %#v %v", connection, err)
	}
}

func TestConnectionAccountAccessIsExplicitAndCannotExceedCurrentPolicy(t *testing.T) {
	store, _ := setupConnectionAccountStore(t)
	createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	createAccountConnection(t, store, "tenant", "token-tenant", "", integrationsdk.ConnectionAccountScopeTenant)
	subject := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-a"}
	values, err := store.ListConnectionAccounts(t.Context(), subject)
	if err != nil || len(values) != 0 {
		t.Fatalf("absent authorization: %v %v", values, err)
	}
	subject.Access = integrationsdk.ConnectionAccountAccess{Personal: true, Tenant: true}
	if _, err = store.ListConnectionAccounts(accountScope(t.Context(), "user-a", false), subject); err == nil {
		t.Fatal("owner scope elevated to tenant")
	}
	values, err = store.ListConnectionAccounts(accountScope(t.Context(), "user-a", true), subject)
	if err != nil || len(values) != 2 {
		t.Fatalf("explicit tenant access: %v %v", values, err)
	}
	denied := integrationmodel.WithAccessScope(t.Context(), integrationmodel.AccessScope{TenantID: "tenant-a", ActorID: "user-a", PermissionKey: "integration.connection_accounts.list", Unrestricted: true, DeniedAll: true})
	if _, err = store.ListConnectionAccounts(denied, subject); err == nil {
		t.Fatal("explicit deny was ignored")
	}
	subject.TenantID = "tenant-b"
	if _, err = store.ListConnectionAccounts(accountScope(t.Context(), "user-a", true), subject); err == nil {
		t.Fatal("cross tenant scope accepted")
	}
}

func TestConnectionAccountOwnershipCannotChangeAndRevokeCanRecoverLostResponse(t *testing.T) {
	store, resolver := setupConnectionAccountStore(t)
	account := createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	admin := accountScope(t.Context(), "admin", true)
	for _, registration := range []integrationsdk.ConnectionAccountRegistration{{Scope: integrationsdk.ConnectionAccountScopePersonal, OwnerUserID: "user-b"}, {Scope: integrationsdk.ConnectionAccountScopeTenant}} {
		if _, err := store.RegisterConnectionAccount(admin, "tenant-a", account.Key, "ignored", registration); err == nil {
			t.Fatal("ownership mutated")
		}
	}
	if _, err := store.RegisterConnectionAccount(admin, "tenant-a", account.Key, "ignored", integrationsdk.ConnectionAccountRegistration{Scope: integrationsdk.ConnectionAccountScopePersonal, OwnerUserID: "user-a"}); err != nil {
		t.Fatal(err)
	}
	subject := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-a", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}
	first, err := store.RevokeConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key, account.UpdatedAt)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := store.RevokeConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key, account.UpdatedAt)
	if err != nil || !reflect.DeepEqual(replay, first) {
		t.Fatalf("lost response retry: %v %v", replay, err)
	}
	if _, err = resolver.ResolveSecretReferences(t.Context(), "tenant-a", map[string]string{"token": "secret:token-a"}); err == nil {
		t.Fatal("revoked material resolved")
	}
}

func TestConnectionAccountTestRejectsBusinessInputsAndHidesProviderDetails(t *testing.T) {
	store, _ := setupConnectionAccountStore(t)
	account := createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	subject := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-a", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}
	for _, request := range []integrationsdk.ConnectionTestRequest{{Operation: "send_mail"}, {Payload: json.RawMessage(`{}`)}, {Input: json.RawMessage(`{}`)}, {Confirm: true}} {
		if _, err := store.TestConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key, request); err == nil {
			t.Fatal("business input accepted")
		}
	}
	value, err := store.TestConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key, integrationsdk.ConnectionTestRequest{})
	if err != nil || !value.Connected {
		t.Fatalf("connection test: %v %v", value, err)
	}
	var recorded int
	if err := store.database.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM _integration_invocations WHERE tenant_id=? AND connection_key=? AND operation=?", subject.TenantID, account.Key, connectionTestOperation).Scan(&recorded); err != nil || recorded != 0 {
		t.Fatalf("personal account test entered release history: count=%d err=%v", recorded, err)
	}
	raw, _ := json.Marshal(value)
	for _, field := range []string{"response", "secret_refs", "config_json", "original-token", "rotated-token"} {
		if strings.Contains(string(raw), field) {
			t.Fatalf("account test exposed %s", field)
		}
	}
	if _, err = store.RevokeConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key, account.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	if _, err = store.TestConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key, integrationsdk.ConnectionTestRequest{}); err == nil {
		t.Fatal("revoked account tested")
	}
}

func TestConnectionAccountTestPersistsOfficialFeishuRateLimitEvidence(t *testing.T) {
	store, _ := setupConnectionAccountStore(t)
	account := createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	provider, found := store.delivery.providers.Provider("crm", "probe")
	if !found {
		t.Fatal("test Provider is unavailable")
	}
	provider.(*refreshResultProvider).succeed = false
	provider.(*refreshResultProvider).providerErrorCode = "feishu_calendar.rate_limit_exceeded"
	subject := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-a", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}
	if _, err := store.TestConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key, integrationsdk.ConnectionTestRequest{}); err == nil {
		t.Fatal("rate-limited connection test unexpectedly succeeded")
	}
	snapshot, err := store.providerRunSnapshot(t.Context(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.FeishuRateLimitForegroundEventsHour != 1 || snapshot.FeishuRateLimitEventsHour != 0 || snapshot.FeishuRateLimitFailures != 0 {
		t.Fatalf("connection-test Feishu rate-limit snapshot=%+v", snapshot)
	}
}

func TestConnectionAccountRejectsCredentialsAlreadyAliasedByLegacyConnections(t *testing.T) {
	store, _ := setupConnectionAccountStore(t)
	admin := accountScope(t.Context(), "admin", true)
	if _, err := store.UpsertSecret(admin, "tenant-a", "aliased", "admin", integrationsdk.SecretInput{Kind: "token", Value: "original-token"}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"legacy-a", "legacy-b"} {
		if _, err := store.UpsertConnection(admin, "tenant-a", key, "admin", integrationsdk.ConnectionInput{ConnectorKey: "crm", ProviderKey: "probe", Status: "active", SecretRefs: map[string]string{"token": "secret:aliased"}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.RegisterConnectionAccount(admin, "tenant-a", "legacy-a", "admin", integrationsdk.ConnectionAccountRegistration{Scope: integrationsdk.ConnectionAccountScopePersonal, OwnerUserID: "user-a"}); err == nil {
		t.Fatal("existing legacy alias was published")
	}
	if _, err := store.connectionAccount(t.Context(), "tenant-a", "legacy-a", nil); !errors.Is(err, errConnectionAccountNotFound) {
		t.Fatal("failed publication persisted ownership", err)
	}
}

func TestConnectionAccountRevocationDuringProviderTestCannotReactivateCredentials(t *testing.T) {
	store, resolver := setupConnectionAccountStore(t)
	account := createAccountConnection(t, store, "personal-a", "token-a", "user-a", integrationsdk.ConnectionAccountScopePersonal)
	subject := integrationsdk.ConnectionAccountSubject{TenantID: "tenant-a", UserID: "user-a", Access: integrationsdk.ConnectionAccountAccess{Personal: true}}
	provider, _ := store.delivery.providers.Provider("crm", "probe")
	provider.(*refreshResultProvider).duringCall = func() {
		if _, err := store.RevokeConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key, account.UpdatedAt); err != nil {
			t.Fatal(err)
		}
	}
	if value, err := store.TestConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key, integrationsdk.ConnectionTestRequest{}); err == nil || value.Connected {
		t.Fatalf("revocation lost to late refresh: %v %v", value, err)
	}
	current, err := store.GetConnectionAccount(accountScope(t.Context(), "user-a", false), subject, account.Key)
	if err != nil || current.Status != "revoked" {
		t.Fatalf("revocation state=%v err=%v", current, err)
	}
	if _, err = resolver.ResolveSecretReferences(t.Context(), "tenant-a", map[string]string{"token": "secret:token-a"}); err == nil {
		t.Fatal("late refresh reactivated credentials")
	}
}
