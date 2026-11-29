package integration

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	integrationsdk "github.com/domainry/domainry-integration-sdk"
	"github.com/domainry/domainry-integration/internal/monitoringmodel"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestProviderRunTraceContinuesDurableProducerWithSafeSelector(t *testing.T) {
	recorder := providerTraceRecorder(t)
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	producer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	executionID := providerRunExecutionID("workspace-a", providerRunKindState, "primary", "poll")
	producer = requestcontext.WithOwnerExecutionID(producer, executionID)
	durable, err := json.Marshal(telemetry.CaptureAsyncLink(producer))
	if err != nil {
		t.Fatal(err)
	}
	_, span := startProviderRunTrace(t.Context(), providerTraceWork{executionID: executionID, traceContext: string(durable), runKind: providerRunKindState, traceAttempt: 2, dueAt: time.Now().Add(-time.Second).UnixMilli()}, time.Now().UTC())
	finishProviderRunTrace(span, "completed", nil)

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans=%d", len(ended))
	}
	observed := ended[0]
	if observed.Name() != providerTaskTraceOperation || observed.SpanKind() != trace.SpanKindConsumer || observed.Parent().TraceID() != traceID || observed.Parent().SpanID() != spanID {
		t.Fatalf("span name=%q kind=%v parent=%v", observed.Name(), observed.SpanKind(), observed.Parent())
	}
	attributes := providerTraceAttributes(observed.Attributes())
	if attributes["domainry.execution_id"] != executionID || attributes["domainry.content.reference"] != monitoringmodel.ContentReference("run", executionID) || attributes["domainry.attempt"] != int64(2) || attributes["domainry.outcome"] != "completed" {
		t.Fatalf("attributes=%v", attributes)
	}
}

func TestProviderRunMaterializationKeepsFrameworkTraceOutsideProviderState(t *testing.T) {
	database, dialect := webPushTestDatabase(t, "provider-run-trace-materialization")
	provider := &backgroundOperationsTestProvider{}
	delivery := NewDeliveryStore(database, dialect, deliveryTestProviders{provider: provider}, emptyDeliveryTestSecrets{})
	management := NewManagementStore(database, dialect, nil, delivery)
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	producer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	if _, err := management.UpsertConnection(producer, "workspace-a", "primary", "admin", connectionInputForTraceTest()); err != nil {
		t.Fatal(err)
	}
	var executionID, traceContext, payload string
	var traceAttempt int
	if err := database.QueryRowContext(t.Context(), `SELECT trace_execution_id,trace_context,trace_attempt,payload_json FROM _integration_provider_runs WHERE workspace_id=? AND run_kind=? AND run_key=?`, "workspace-a", providerRunKindState, "poll").Scan(&executionID, &traceContext, &traceAttempt, &payload); err != nil {
		t.Fatal(err)
	}
	if executionID != providerRunExecutionID("workspace-a", providerRunKindState, "primary", "poll") || !strings.Contains(traceContext, traceID.String()) || !strings.Contains(traceContext, executionID) || traceAttempt != 0 {
		t.Fatalf("execution=%q trace=%s attempt=%d", executionID, traceContext, traceAttempt)
	}
	if strings.Contains(payload, traceID.String()) || strings.Contains(payload, telemetry.AsyncPayloadKey) {
		t.Fatalf("framework trace leaked into provider state: %s", payload)
	}
}

func connectionInputForTraceTest() integrationsdk.ConnectionInput {
	return integrationsdk.ConnectionInput{ConnectorKey: "crm", ProviderKey: "background", Name: "Primary", Status: "active"}
}

func TestIntegrationTraceDetailIsWorkspaceScopedRedactedAndBounded(t *testing.T) {
	database, dialect := webPushTestDatabase(t, "provider-run-trace-detail")
	store := NewManagementStore(database, dialect, nil, nil)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	executionID := providerRunExecutionID("workspace-a", providerRunKindState, "connection-secret", "poll")
	if _, err := database.ExecContext(t.Context(), `INSERT INTO _integration_provider_runs (workspace_id,run_kind,run_key,connector_key,provider_key,connection_key,task_key,state_version,operation_key,contract_sha256,payload_json,trace_execution_id,trace_context,trace_attempt,progress_json,status,last_error_code,attempt_count,due_at,last_success_at,lease_owner,lease_expires_at,fencing_token,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"workspace-a", providerRunKindState, "poll", "crm", "google", "connection-secret", "gmail_sync", 2, "", "contract-digest", `{"access_token":"payload-secret"}`, executionID, `{"trace_id":"trace-secret"}`, 2, `{"phase":"bootstrap.inbox","unit":"message","completed_units":40,"total_units":100,"initialization_complete":false}`, "failed", "google.http_429", 1, now.UnixMilli(), now.Add(-time.Minute).UnixMilli(), "worker-secret", now.Add(time.Minute).UnixMilli(), 8, now.Add(-time.Hour).UnixMilli(), now.UnixMilli()); err != nil {
		t.Fatal(err)
	}
	attempt := 2
	request := monitoringcontract.TraceDetailRequest{ContractVersion: monitoringcontract.TraceDetailContractVersion, Owner: "integration", OwnerExecutionID: executionID, ContentReference: monitoringmodel.ContentReference("run", executionID), SpanKind: "integration", OperationKey: providerTaskTraceOperation, Attempt: &attempt}
	principal := monitoringcontract.TraceDetailPrincipal{WorkspaceID: "workspace-a", SubjectID: "operator", RequestID: "0123456789abcdef0123456789abcdef"}
	detail, err := store.IntegrationTraceDetail(t.Context(), request, principal)
	if err != nil {
		t.Fatal(err)
	}
	if err = detail.ValidateFor(request); err != nil {
		t.Fatalf("invalid detail: %v\n%+v", err, detail)
	}
	encoded, _ := json.Marshal(detail)
	text := string(encoded)
	for _, forbidden := range []string{"payload-secret", "connection-secret", "trace-secret", "worker-secret", `"lease_owner":`, `"fencing_token":`, `"trace_context":`} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("private/internal value %q escaped into detail: %s", forbidden, text)
		}
	}
	for _, required := range []string{"gmail_sync", "google.http_429", "bootstrap.inbox", "completed_units"} {
		if !strings.Contains(text, required) {
			t.Fatalf("authorized evidence %q missing: %s", required, text)
		}
	}
	foreign := principal
	foreign.WorkspaceID = "workspace-b"
	if _, err = store.IntegrationTraceDetail(t.Context(), request, foreign); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorNotFound {
		t.Fatalf("cross-workspace lookup err=%v", err)
	}
	request.ContentReference = monitoringmodel.ContentReference("run", "invented")
	if _, err = store.IntegrationTraceDetail(t.Context(), request, principal); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorNotFound {
		t.Fatalf("forged reference err=%v", err)
	}
	section, err := integrationTraceDetailSection("state", "State", map[string]any{"value": strings.Repeat("x", monitoringcontract.TraceDetailMaxSectionBytes+1)})
	if err != nil || !section.Truncated || section.Validate() != nil {
		t.Fatalf("bounded section=%+v err=%v", section, err)
	}
}

func providerTraceRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(t.Context())
		otel.SetTracerProvider(previous)
	})
	return recorder
}

func providerTraceAttributes(values []attribute.KeyValue) map[string]any {
	out := make(map[string]any, len(values))
	for _, value := range values {
		out[string(value.Key)] = value.Value.AsInterface()
	}
	return out
}
