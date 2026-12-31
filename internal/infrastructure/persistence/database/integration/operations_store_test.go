package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-foundation/entityid"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	integrationmodel "github.com/domainry/domainry-integration/internal/domain/integration/model"
	ormdialect "github.com/domainry/domainry-orm/dialect"
	"github.com/domainry/domainry-orm/query"
	_ "modernc.org/sqlite"
)

type operationsTestProvider struct {
	calls      int
	duringCall func()
}

func (*operationsTestProvider) Descriptor() connector.ProviderDescriptor {
	return connector.ProviderDescriptor{
		ConnectorKey: "crm", ProviderKey: "probe",
		Operations: []connector.OperationDescriptor{{ConnectorKey: "crm", ProviderKey: "probe", Key: "lookup", Mode: connector.ModeCall, ContractSHA256: strings.Repeat("c", 64)}},
	}
}

func (p *operationsTestProvider) Call(_ context.Context, request connector.CallRequest) (connector.CallResult, error) {
	p.calls++
	if p.duringCall != nil {
		p.duringCall()
	}
	return connector.CallResult{Payload: json.RawMessage(`{"found":true}`), ResponseRef: "response-1"}, nil
}

func (*operationsTestProvider) VerifyWebhook(_ context.Context, request connector.VerifyWebhookRequest) (connector.VerifiedWebhook, error) {
	return connector.VerifiedWebhook{
		EventType: "contact.changed", ExternalID: "external-event-1",
		Payload:          json.RawMessage(`{"contact":{"id":"contact-1","name":"Ada"},"command":"contact.sync"}`),
		Security:         &connector.WebhookSecurityEvidence{SignatureVerified: request.Secrets["token"] == "plain-token", Nonce: "provider-nonce-1"},
		ExternalIdentity: &connector.WebhookExternalIdentity{Subject: "contact-1", Name: "Ada"},
	}, nil
}

type operationsTriggerProbe struct {
	calls   int
	request integrationsdk.TriggerRequest
}

type backgroundOperationsTestProvider struct {
	calls       int
	commitCalls int
	processErr  error
}

func (*backgroundOperationsTestProvider) Descriptor() connector.ProviderDescriptor {
	return connector.ProviderDescriptor{ConnectorKey: "crm", ProviderKey: "background", ProviderRevision: "1.0.0", Operations: []connector.OperationDescriptor{{
		ConnectorKey: "crm", ProviderKey: "background", Key: "ack", Mode: connector.ModeEnqueue, ContractSHA256: strings.Repeat("e", 64),
		Reliability: connector.ReliabilityContract{Effect: connector.EffectWrite, Idempotency: connector.IdempotencyContract{Strategy: connector.IdempotencyNatural}, Reconciliation: connector.ReconciliationNone, Compensation: connector.CompensationContract{Mode: connector.CompensationNone}},
	}}}
}
func (p *backgroundOperationsTestProvider) Call(context.Context, connector.CallRequest) (connector.CallResult, error) {
	p.commitCalls++
	return connector.CallResult{ResponseRef: "background-commit-receipt"}, nil
}
func (*backgroundOperationsTestProvider) BackgroundTasks(connector.Connection) []connector.BackgroundTaskDescriptor {
	return []connector.BackgroundTaskDescriptor{{Key: "poll", StateVersion: 1}}
}
func (p *backgroundOperationsTestProvider) ProcessBackground(context.Context, connector.BackgroundRequest) (connector.BackgroundResult, error) {
	p.calls++
	if p.processErr != nil {
		return connector.BackgroundResult{}, p.processErr
	}
	return connector.BackgroundResult{
		State: json.RawMessage(`{"cursor":"next"}`), NextDueAt: time.Now().UTC().Add(time.Hour),
		Events: []connector.BackgroundEvent{{ExternalID: "polled-1", EventType: "contact.changed", Payload: json.RawMessage(`{"contact":{"id":"contact-2"}}`)}},
		Commit: []connector.BackgroundCommit{{OperationKey: "ack", ContractSHA256: strings.Repeat("e", 64), Payload: json.RawMessage(`{"external_id":"polled-1"}`)}},
	}, nil
}

func (p *operationsTriggerProbe) Trigger(_ context.Context, request integrationsdk.TriggerRequest) (integrationsdk.RuntimeExecutionReceipt, error) {
	p.calls++
	p.request = request
	return integrationsdk.RuntimeExecutionReceipt{
		EventID: request.EventID, MappingKey: request.MappingKey, ExecutionID: "action-1",
		TargetType: request.Target.Type, Status: "succeeded", CompletedAt: "2026-08-31T00:00:00Z",
	}, nil
}

func TestOperationsStoreOwnsCallWebhookMappingAndRuntimeReceipt(t *testing.T) {
	for _, kind := range []string{"", "contact", "create"} {
		t.Run("mapping_"+kind, func(t *testing.T) { exerciseMapping(t, kind) })
	}
}
func exerciseMapping(t *testing.T, kind string) {
	exerciseMappingAt(t, kind, "file:integration-operations?mode=memory&cache=shared", false)
}

func TestResourceLinkLostAcknowledgement(t *testing.T) {
	exerciseMappingAt(t, "contact", filepath.Join(t.TempDir(), "handoff.db"), true)
}

func exerciseMappingAt(t *testing.T, kind, dsn string, lostAck bool) {
	path, wantRecord := "contact.id", "contact-1"
	if kind == "create" {
		kind, path, wantRecord = "", "", ""
	}
	database, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	rawDialect, _ := ormdialect.New(ormdialect.SQLite)
	dialect := rawDialect.WithSchema("")
	migrations, err := SchemaMigrations("sqlite", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		for _, statement := range migration.Statements {
			if _, err := database.ExecContext(t.Context(), statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	insert, args, err := query.NewInsertBuilder(dialect, "_integration_connections").
		Columns("connection_key", "tenant_id", "connector_key", "provider_key", "name", "status", "config_json", "secret_refs_json", "created_by", "created_at", "updated_at").
		Values("primary", "tenant-a", "crm", "probe", "Primary", "active", `{}`, `{"token":"secret:token"}`, "admin", timestampMillis("2026-01-01T00:00:00Z"), timestampMillis("2026-01-01T00:00:00Z")).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.ExecContext(t.Context(), insert, args...); err != nil {
		t.Fatal(err)
	}

	provider := &operationsTestProvider{}
	providers := deliveryTestProviders{provider: provider}
	delivery := NewDeliveryStore(database, dialect, providers, deliveryTestSecrets{})
	trigger := &operationsTriggerProbe{}
	definitions := newTestDefinitionStore()
	store := NewOperationsStore(database, dialect, delivery, trigger, definitions)
	requirements := NewRequirementsStore(database, dialect, providers, definitions)
	if err := requirements.SynchronizeEventMappings(t.Context(), []integrationmodel.EventMappingRequirement{{
		Key: "contact-change", TenantID: "tenant-a", Provider: "probe", ConnectionKey: "primary",
		EventType: "contact.changed", CommandPrefix: "contact.", TargetType: "action", ObjectKey: "contact",
		ResourceKind: kind, RecordIDPath: path, ActionKey: "sync", ActionInput: map[string]string{"name": "contact.name"},
		EventFields: []integrationmodel.EventFieldRequirement{{Path: "contact.id", Type: "text", Required: true}, {Path: "contact.name", Type: "text"}, {Path: "command", Type: "text"}},
		Payload:     map[string]any{"source": "webhook"}, Enabled: true,
	}}); err != nil {
		t.Fatal(err)
	}

	call := integrationmodel.ProviderCallRequest{RequestID: "request-1", TenantID: "tenant-a", ConnectorKey: "crm", ConnectionKey: "primary", Operation: "lookup", Payload: json.RawMessage(`{"id":"contact-1"}`)}
	for attempt := 0; attempt < 2; attempt++ {
		result, err := store.Call(t.Context(), call)
		if err != nil || result.Invocation.Status != "succeeded" || string(result.Response) != `{"found":true}` {
			t.Fatalf("attempt=%d result=%#v err=%v", attempt, result, err)
		}
	}
	if provider.calls != 1 {
		t.Fatalf("provider calls=%d, want 1", provider.calls)
	}
	recent, err := store.ListInvocations(t.Context(), integrationmodel.InvocationQuery{TenantID: "tenant-a", CreatedFrom: "2000-01-01T00:00:00Z", Limit: 10})
	if err != nil || len(recent) != 1 {
		t.Fatalf("recent invocations=%#v err=%v", recent, err)
	}
	future, err := store.ListInvocations(t.Context(), integrationmodel.InvocationQuery{TenantID: "tenant-a", CreatedFrom: "2100-01-01T00:00:00Z", Limit: 10})
	if err != nil || len(future) != 0 {
		t.Fatalf("future invocations=%#v err=%v", future, err)
	}

	var bindAfterArrival func()

	if kind != "" {
		wantRecord = "record-92"
		link := integrationsdk.ResourceLink{Object: "contact", Record: wantRecord, Kind: kind, External: "contact-1", Actor: "admin", Source: "sync"}
		commit := func(id string) error {
			raw, _ := json.Marshal(link)
			_, e := delivery.Accept(t.Context(), integrationmodel.DeliveryRequest{Operation: integrationsdk.ResourceLinkOperation, MessageID: "resource:" + id, TenantID: "tenant-a", ConnectorKey: "crm", ConnectionKey: "primary", Payload: raw})
			return e
		}
		bindAfterArrival = func() {
			if lostAck {
				raw, err := json.Marshal(link)
				if err != nil {
					t.Fatal(err)
				}
				deliverWithoutAcknowledgement(t, dsn, raw)
				value, err := delivery.lookupResource(t.Context(), database, "tenant-a", "primary", resourceHash("probe", kind, "contact-1"))
				if err != nil || value.Revision != 1 || value.Record != wantRecord {
					t.Fatal("child did not commit", value, err)
				}
			}
			for _, id := range []string{"one", "one"} {
				if e := commit(id); e != nil {
					t.Fatal(e)
				}
			}
			link.Record = "other"
			if commit("one") == nil || commit("two") == nil {
				t.Fatal("accepted conflicting owner")
			}
			link.Record = wantRecord
			link.Release = true
			if e := commit("three"); e != nil {
				t.Fatal(e)
			}
			link.Release = false
			if e := commit("one"); e != nil {
				t.Fatal(e)
			}
			v, e := delivery.lookupResource(t.Context(), database, "tenant-a", "primary", resourceHash("probe", kind, "contact-1"))
			if e != nil || v.Status != "released" || v.Revision != 2 {
				t.Fatal(v, e)
			}
			if e := commit("four"); e != nil {
				t.Fatal(e)
			}
			link.Kind = "invoice"
			link.External = "invoice-3"
			link.ParentKind = kind
			link.Parent = "contact-1"
			if e := commit("child"); e != nil {
				t.Fatal(e)
			}
		}
	}
	webhook := integrationmodel.WebhookRequest{TenantID: "tenant-a", ConnectorKey: "crm", ConnectionKey: "primary", Body: []byte(`{}`), ReceivedAt: time.Date(2026, 8, 31, 0, 0, 0, 0, time.UTC)}
	for attempt := 0; attempt < 2; attempt++ {
		receipt, err := store.AcceptWebhook(t.Context(), webhook)
		if err != nil || receipt.Event.Status != "received" || receipt.Event.Execution != nil {
			t.Fatalf("attempt=%d receipt=%#v err=%v", attempt, receipt, err)
		}
	}
	if trigger.calls != 0 {
		t.Fatalf("webhook acceptance must not synchronously trigger Runtime: calls=%d", trigger.calls)
	}
	if bindAfterArrival != nil {
		count, e := store.ProcessDueEvents(t.Context(), "early", 10)
		if count != 1 || e != nil || trigger.calls != 0 {
			t.Fatal(count, e, trigger.calls)
		}
		var status string
		var attempts int
		if e = database.QueryRowContext(t.Context(), "SELECT status,attempt_count FROM _integration_events LIMIT 1").Scan(&status, &attempts); e != nil || status != "awaiting_resource" || attempts != 0 {
			t.Fatal(e, status, attempts)
		}
		if count, e = store.ProcessDueEvents(t.Context(), "idle", 10); count != 0 || e != nil {
			t.Fatal(count, e)
		}
		bindAfterArrival()
	}
	processed, err := store.ProcessDueEvents(t.Context(), "worker-1", 10)
	if err != nil || processed != 1 {
		t.Fatalf("processed=%d err=%v", processed, err)
	}
	if lostAck {
		if count, err := store.ProcessDueEvents(t.Context(), "worker-recovery", 10); err != nil || count != 0 {
			t.Fatal("reprocessed committed event", count, err)
		}
	}
	if trigger.calls != 1 {
		t.Fatalf("trigger calls=%d, want 1", trigger.calls)
	}
	expectedEventID, _ := entityid.Derive("intevt", "integration.webhook-event", "tenant-a", "probe", "primary", "external-event-1")
	event, err := store.GetEvent(t.Context(), "tenant-a", expectedEventID)
	if err != nil || event.Status != "processed" || event.Execution == nil || event.Execution.ExecutionID != "action-1" {
		t.Fatalf("event=%#v err=%v", event, err)
	}
	var executionJSON string
	if err := database.QueryRowContext(t.Context(), `SELECT execution_json FROM _integration_events WHERE tenant_id=? LIMIT 1`, "tenant-a").Scan(&executionJSON); err != nil || !strings.Contains(executionJSON, `"completed_at":1788134400000`) {
		t.Fatalf("execution receipt must store completed_at as Unix milliseconds: json=%s err=%v", executionJSON, err)
	}
	if trigger.request.Target.ObjectKey != "contact" || trigger.request.Target.RecordID != wantRecord || trigger.request.Target.ActionKey != "sync" || trigger.request.Target.Input["name"] != "Ada" || trigger.request.Target.Input["source"] != "webhook" {
		t.Fatalf("trigger request=%#v", trigger.request)
	}
	if trigger.request.MappingRevision == "" || trigger.request.Source.Provider != "probe" || trigger.request.Source.EventType != "contact.changed" || trigger.request.Source.ExternalID != "external-event-1" || trigger.request.Source.ReceivedAt != webhook.ReceivedAt.Format(time.RFC3339Nano) {
		t.Fatalf("trigger provenance=%#v", trigger.request)
	}
	if trigger.request.Principal.OwnerUserID != "admin" {
		t.Fatalf("trigger owner=%#v", trigger.request.Principal)
	}
}

func TestOperationsStoreMapsVerifiedEventToFiniteAgentTargetAndCurrentIdentity(t *testing.T) {
	database, err := sql.Open("sqlite", "file:integration-agent-event?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	rawDialect, _ := ormdialect.New(ormdialect.SQLite)
	dialect := rawDialect.WithSchema("")
	migrations, err := SchemaMigrations("sqlite", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		for _, statement := range migration.Statements {
			if _, err = database.ExecContext(t.Context(), statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	insert, args, err := query.NewInsertBuilder(dialect, "_integration_connections").
		Columns("connection_key", "tenant_id", "connector_key", "provider_key", "name", "status", "config_json", "secret_refs_json", "created_by", "created_at", "updated_at").
		Values("primary", "tenant-a", "crm", "probe", "Primary", "active", `{}`, `{"token":"secret:token"}`, "admin", timestampMillis("2026-01-01T00:00:00Z"), timestampMillis("2026-01-01T00:00:00Z")).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = database.ExecContext(t.Context(), insert, args...); err != nil {
		t.Fatal(err)
	}
	if _, err = database.ExecContext(t.Context(), `INSERT INTO _integration_external_identities (identity_key,tenant_id,provider,external_subject,external_subject_type,external_name,external_organization,external_department,external_group,external_bot_id,actor_id,role_key,status,last_resolved_at,created_by,created_at,updated_at,disabled_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"contact-1", "tenant-a", "probe", "contact-1", "user", "Ada", "", "", "", "", "user-7", "support", "active", int64(0), "admin", timestampMillis("2026-01-01T00:00:00Z"), timestampMillis("2026-01-01T00:00:00Z"), int64(0)); err != nil {
		t.Fatal(err)
	}
	provider := &operationsTestProvider{}
	providers := deliveryTestProviders{provider: provider}
	delivery := NewDeliveryStore(database, dialect, providers, deliveryTestSecrets{})
	trigger := &operationsTriggerProbe{}
	definitions := newTestDefinitionStore()
	store := NewOperationsStore(database, dialect, delivery, trigger, definitions)
	requirements := NewRequirementsStore(database, dialect, providers, definitions)
	if err = requirements.SynchronizeEventMappings(t.Context(), []integrationmodel.EventMappingRequirement{{
		Key: "contact-agent", TenantID: "tenant-a", Provider: "probe", ConnectionKey: "primary", EventType: "contact.changed", TargetType: "agent_task",
		AgentID: "support-agent", ConversationID: "conversation-support", AgentTaskMode: "start", AgentInput: map[string]string{"customer_name": "contact.name"},
		EventFields:      []integrationmodel.EventFieldRequirement{{Path: "contact.id", Type: "text", Required: true}, {Path: "contact.name", Type: "text"}},
		ExternalIdentity: integrationmodel.ExternalIdentityMappingRequirement{Provider: "probe", SubjectPath: "contact.id", OnUnmapped: "error"},
		Payload:          map[string]any{"goal": "Review changed contact", "allowed_tools": []any{}}, Enabled: true,
	}}); err != nil {
		t.Fatal(err)
	}
	webhook := integrationmodel.WebhookRequest{TenantID: "tenant-a", ConnectorKey: "crm", ConnectionKey: "primary", Body: []byte(`{}`), ReceivedAt: time.Date(2026, 9, 16, 9, 30, 0, 0, time.UTC)}
	receipt, err := store.AcceptWebhook(t.Context(), webhook)
	if err != nil || receipt.Event.Status != "received" || trigger.calls != 0 {
		t.Fatalf("receipt=%+v trigger=%+v err=%v", receipt, trigger, err)
	}
	processed, err := store.ProcessDueEvents(t.Context(), "worker-agent", 10)
	if err != nil || processed != 1 || trigger.calls != 1 {
		t.Fatalf("processed=%d trigger=%+v err=%v", processed, trigger, err)
	}
	request := trigger.request
	if request.Target.Type != "agent_task" || request.Target.AgentID != "support-agent" || request.Target.ConversationID != "conversation-support" || request.Target.AgentTaskMode != "start" || request.Target.RelatedTaskID != "" ||
		request.Target.Input["goal"] != "Review changed contact" || request.Target.Input["customer_name"] != "Ada" || request.Principal.ActorID != "user-7" || request.Principal.RoleKey != "support" || len(request.MappingRevision) != 64 || request.Source.ReceivedAt != webhook.ReceivedAt.Format(time.RFC3339Nano) {
		t.Fatalf("Agent trigger request=%#v", request)
	}
}

func TestOperationsStoreMapsVerifiedEventToFiniteAutomationAndCurrentOwner(t *testing.T) {
	database, err := sql.Open("sqlite", "file:integration-automation-event?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	rawDialect, _ := ormdialect.New(ormdialect.SQLite)
	dialect := rawDialect.WithSchema("")
	migrations, err := SchemaMigrations("sqlite", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		for _, statement := range migration.Statements {
			if _, err = database.ExecContext(t.Context(), statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	insert, args, err := query.NewInsertBuilder(dialect, "_integration_connections").
		Columns("connection_key", "tenant_id", "connector_key", "provider_key", "name", "status", "config_json", "secret_refs_json", "created_by", "created_at", "updated_at").
		Values("primary", "tenant-a", "crm", "probe", "Primary", "active", `{}`, `{"token":"secret:token"}`, "admin", timestampMillis("2026-01-01T00:00:00Z"), timestampMillis("2026-01-01T00:00:00Z")).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = database.ExecContext(t.Context(), insert, args...); err != nil {
		t.Fatal(err)
	}
	provider := &operationsTestProvider{}
	providers := deliveryTestProviders{provider: provider}
	delivery := NewDeliveryStore(database, dialect, providers, deliveryTestSecrets{})
	trigger := &operationsTriggerProbe{}
	definitions := newTestDefinitionStore()
	store := NewOperationsStore(database, dialect, delivery, trigger, definitions)
	requirements := NewRequirementsStore(database, dialect, providers, definitions)
	if err = requirements.SynchronizeEventMappings(t.Context(), []integrationmodel.EventMappingRequirement{{
		Key: "contact-automation", TenantID: "tenant-a", Provider: "probe", ConnectionKey: "primary", EventType: "contact.changed", TargetType: "automation",
		AutomationRuleKey: "contact.webhook", AutomationInput: map[string]string{"contact_name": "contact.name"},
		EventFields: []integrationmodel.EventFieldRequirement{{Path: "contact.name", Type: "text"}}, Payload: map[string]any{"source": "webhook"}, Enabled: true,
	}}); err != nil {
		t.Fatal(err)
	}
	webhook := integrationmodel.WebhookRequest{TenantID: "tenant-a", ConnectorKey: "crm", ConnectionKey: "primary", Body: []byte(`{}`), ReceivedAt: time.Date(2026, 9, 17, 8, 0, 0, 0, time.UTC)}
	receipt, err := store.AcceptWebhook(t.Context(), webhook)
	if err != nil || receipt.Event.Status != "received" || trigger.calls != 0 {
		t.Fatalf("receipt=%+v trigger=%+v err=%v", receipt, trigger, err)
	}
	processed, err := store.ProcessDueEvents(t.Context(), "worker-automation", 10)
	if err != nil || processed != 1 || trigger.calls != 1 {
		t.Fatalf("processed=%d trigger=%+v err=%v", processed, trigger, err)
	}
	request := trigger.request
	if request.Target.Type != "automation" || request.Target.AutomationRuleKey != "contact.webhook" || request.Target.Input["contact_name"] != "Ada" || request.Target.Input["source"] != "webhook" {
		t.Fatalf("Automation trigger target=%#v", request.Target)
	}
	if request.Principal.OwnerUserID != "admin" || request.Principal.ActorID != "" || len(request.MappingRevision) != 64 || request.Source.ExternalID != "external-event-1" || request.Source.ReceivedAt != webhook.ReceivedAt.Format(time.RFC3339Nano) {
		t.Fatalf("Automation trigger provenance=%#v principal=%#v", request, request.Principal)
	}
}

func TestOperationsStoreSensitiveCallNeverPersistsPlaintext(t *testing.T) {
	database, err := sql.Open("sqlite", "file:integration-sensitive-operations?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	rawDialect, _ := ormdialect.New(ormdialect.SQLite)
	dialect := rawDialect.WithSchema("")
	migrations, err := SchemaMigrations("sqlite", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		for _, statement := range migration.Statements {
			if _, err := database.ExecContext(t.Context(), statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	insert, args, err := query.NewInsertBuilder(dialect, "_integration_connections").
		Columns("connection_key", "tenant_id", "connector_key", "provider_key", "name", "status", "config_json", "secret_refs_json", "created_by", "created_at", "updated_at").
		Values("primary", "tenant-a", "crm", "probe", "Primary", "active", `{}`, `{"token":"secret:token"}`, "admin", timestampMillis("2026-01-01T00:00:00Z"), timestampMillis("2026-01-01T00:00:00Z")).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.ExecContext(t.Context(), insert, args...); err != nil {
		t.Fatal(err)
	}
	provider := &operationsTestProvider{}
	var duringCallMetadata string
	var duringCallReadErr error
	provider.duringCall = func() {
		duringCallReadErr = database.QueryRowContext(t.Context(), "SELECT metadata_json FROM _integration_invocations WHERE request_ref = ?", "otp-1").Scan(&duringCallMetadata)
	}
	delivery := NewDeliveryStore(database, dialect, deliveryTestProviders{provider: provider}, deliveryTestSecrets{})
	store := NewOperationsStore(database, dialect, delivery, nil, newTestDefinitionStore())
	request := integrationmodel.ProviderCallRequest{
		RequestID: "otp-1", TenantID: "tenant-a", ConnectorKey: "crm", ConnectionKey: "primary", Operation: "lookup",
		Payload: json.RawMessage(`{"pin":"917204","destination":"+15555550123"}`), PersistenceMode: integrationmodel.ProviderCallPersistenceSensitive, MaskedDestination: "+1*******0123",
	}
	result, err := store.Call(t.Context(), request)
	if err != nil || result.Invocation.Status != "succeeded" || string(result.Response) != `{"found":true}` {
		t.Fatalf("sensitive call result=%#v err=%v", result, err)
	}
	if duringCallReadErr != nil {
		t.Fatalf("read invocation while provider was handling payload: %v", duringCallReadErr)
	}
	if strings.Contains(duringCallMetadata, "917204") || strings.Contains(duringCallMetadata, "+15555550123") {
		t.Fatalf("sensitive payload was transiently persisted before provider return: %s", duringCallMetadata)
	}
	var persisted string
	if err := database.QueryRowContext(t.Context(), "SELECT metadata_json FROM _integration_invocations WHERE request_ref = ?", "otp-1").Scan(&persisted); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(persisted, "917204") || strings.Contains(persisted, "+15555550123") || strings.Contains(persisted, `"request"`) || strings.Contains(persisted, `"response"`) {
		t.Fatalf("sensitive payload entered invocation evidence: %s", persisted)
	}
	if strings.Contains(persisted, `"request_sha256"`) || strings.Contains(persisted, `"response_ref_sha256"`) || !strings.Contains(persisted, `"masked_destination":"+1*******0123"`) {
		t.Fatalf("sensitive audit evidence incomplete: %s", persisted)
	}
	if result.Invocation.ResponseRef != "" {
		t.Fatalf("sensitive response reference was not redacted: invocation=%#v metadata=%s", result.Invocation, persisted)
	}
	replay, err := store.Call(t.Context(), request)
	if err != nil || len(replay.Response) != 0 || provider.calls != 1 {
		t.Fatalf("sensitive replay result=%#v calls=%d err=%v", replay, provider.calls, err)
	}
}

func TestLocalWorkersPersistProviderStateBeforeDispatchingEvent(t *testing.T) {
	database, err := sql.Open("sqlite", "file:integration-provider-worker?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	rawDialect, _ := ormdialect.New(ormdialect.SQLite)
	dialect := rawDialect.WithSchema("")
	migrations, err := SchemaMigrations("sqlite", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		for _, statement := range migration.Statements {
			if _, err := database.ExecContext(t.Context(), statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	insert, args, err := query.NewInsertBuilder(dialect, "_integration_connections").Columns("connection_key", "tenant_id", "connector_key", "provider_key", "name", "status", "config_json", "secret_refs_json", "created_by", "created_at", "updated_at").Values("primary", "tenant-a", "crm", "background", "Primary", "active", `{}`, `{}`, "admin", timestampMillis("2026-01-01T00:00:00Z"), timestampMillis("2026-01-01T00:00:00Z")).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.ExecContext(t.Context(), insert, args...); err != nil {
		t.Fatal(err)
	}
	provider := &backgroundOperationsTestProvider{}
	providers := deliveryTestProviders{provider: provider}
	delivery := NewDeliveryStore(database, dialect, providers, emptyDeliveryTestSecrets{})
	trigger := &operationsTriggerProbe{}
	definitions := newTestDefinitionStore()
	operations := NewOperationsStore(database, dialect, delivery, trigger, definitions)
	requirements := NewRequirementsStore(database, dialect, providers, definitions)
	if err := requirements.SynchronizeEventMappings(t.Context(), []integrationmodel.EventMappingRequirement{{Key: "contact-change", TenantID: "tenant-a", Provider: "background", EventType: "contact.changed", TargetType: "action", ObjectKey: "contact", RecordIDPath: "contact.id", ActionKey: "sync", EventFields: []integrationmodel.EventFieldRequirement{{Path: "contact.id", Type: "text", Required: true}}, Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	workers := NewWorkerStore(database, dialect, delivery, operations, "runtime-a")
	// Force the previously flaky precision prefix: .123Z sorts after .1231Z,
	// although the second instant is later. Do not rely on the machine clock.
	materializedAt := time.Date(2026, 9, 11, 10, 0, 0, 123000000, time.UTC)
	if err := materializeProviderTasks(t.Context(), database, dialect, providers, nil, connector.Connection{
		Key: "primary", TenantID: "tenant-a", ConnectorKey: "crm", ProviderKey: "background", Name: "Primary", Status: "active",
	}, materializedAt); err != nil {
		t.Fatal(err)
	}
	clockCalls := 0
	workers.clock = func() time.Time {
		clockCalls++
		nanos := 123000000
		if clockCalls > 1 {
			nanos = 123100000
		}
		return time.Date(2026, 9, 11, 10, 0, 0, nanos, time.UTC)
	}
	processed, err := workers.ProcessDueProviderTasks(t.Context(), 10)
	if err != nil || processed != 2 || provider.calls != 1 || provider.commitCalls != 1 {
		t.Fatalf("processed=%d provider_calls=%d commit_calls=%d err=%v", processed, provider.calls, provider.commitCalls, err)
	}
	var state, status string
	var lastSuccessAt int64
	if err := database.QueryRowContext(t.Context(), "SELECT payload_json,status,last_success_at FROM _integration_provider_runs WHERE run_kind=? AND run_key=?", providerRunKindState, "poll").Scan(&state, &status, &lastSuccessAt); err != nil {
		t.Fatal(err)
	}
	if state != `{"cursor":"next"}` || status != "ready" || lastSuccessAt != materializedAt.UnixMilli() {
		t.Fatalf("state=%s status=%s last_success_at=%d", state, status, lastSuccessAt)
	}
	var stateRuns, commitRuns int
	if err := database.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM _integration_provider_runs WHERE run_kind=?", providerRunKindState).Scan(&stateRuns); err != nil {
		t.Fatal(err)
	}
	if err := database.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM _integration_provider_runs WHERE run_kind=?", providerRunKindCommit).Scan(&commitRuns); err != nil {
		t.Fatal(err)
	}
	if stateRuns != 1 || commitRuns != 1 {
		t.Fatalf("provider run kinds state=%d commit=%d", stateRuns, commitRuns)
	}
	processed, err = workers.ProcessDueEvents(t.Context(), 10)
	if err != nil || processed != 1 || trigger.calls != 1 || trigger.request.Target.RecordID != "contact-2" {
		t.Fatalf("processed=%d trigger=%#v err=%v", processed, trigger, err)
	}
	// SQL deliberately scans the whole current second. Precision checks must
	// still prevent a slightly future deadline or an unexpired lease from firing.
	for _, deadline := range []struct{ due, lease int64 }{
		{time.Date(2026, 9, 11, 10, 0, 0, 124000000, time.UTC).UnixMilli(), 0},
		{time.Date(2026, 9, 11, 10, 0, 0, 123000000, time.UTC).UnixMilli(), time.Date(2026, 9, 11, 10, 0, 0, 124000000, time.UTC).UnixMilli()},
	} {
		if _, err := database.ExecContext(t.Context(), "UPDATE _integration_provider_runs SET due_at=?,lease_expires_at=? WHERE run_kind=? AND run_key=?", deadline.due, deadline.lease, providerRunKindState, "poll"); err != nil {
			t.Fatal(err)
		}
		processed, err := workers.processProviderTasks(t.Context(), 10)
		if err != nil || processed != 0 || provider.calls != 1 || provider.commitCalls != 1 {
			t.Fatalf("future work claimed: processed=%d calls=%d commit_calls=%d err=%v", processed, provider.calls, provider.commitCalls, err)
		}
	}

}
