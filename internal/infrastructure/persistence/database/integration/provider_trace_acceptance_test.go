package integration

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	connector "github.com/domainry/domainry-connector-sdk"
	"github.com/domainry/domainry-foundation/telemetry"
	"go.opentelemetry.io/otel"
)

func TestProviderTraceHTTPAcceptance(t *testing.T) {
	if os.Getenv("INTEGRATION_MONITORING_TRACE_ACCEPTANCE") != "1" {
		t.Skip("set INTEGRATION_MONITORING_TRACE_ACCEPTANCE=1 to export the trace acceptance run")
	}
	endpoint := strings.TrimSpace(os.Getenv("INTEGRATION_MONITORING_OTLP_ENDPOINT"))
	if endpoint == "" {
		t.Fatal("INTEGRATION_MONITORING_OTLP_ENDPOINT is required")
	}
	previousProvider := otel.GetTracerProvider()
	shutdown, err := telemetry.Initialize(t.Context(), telemetry.Config{
		ServiceName: "domainry-integration", ServiceVersion: "trace-acceptance",
		Exporter: telemetry.ExporterOTLPHTTP, Endpoint: endpoint, Insecure: true, SampleRatio: 1, ExportTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := shutdown(context.Background()); err != nil {
			t.Error(err)
		}
		otel.SetTracerProvider(previousProvider)
	}()

	database, dialect := webPushTestDatabase(t, "provider-trace-http-acceptance")
	provider := &backgroundOperationsTestProvider{processErr: connector.RetryableError("integration.acceptance_failed", errors.New("acceptance dependency unavailable"))}
	delivery := NewDeliveryStore(database, dialect, deliveryTestProviders{provider: provider}, emptyDeliveryTestSecrets{})
	management := NewManagementStore(database, dialect, nil, delivery)
	handler := telemetry.HTTPRoute("PUT /integration/v1/connections/{connection}", http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if _, upsertErr := management.UpsertConnection(request.Context(), "workspace-a", "primary", "admin", connectionInputForTraceTest()); upsertErr != nil {
			http.Error(writer, upsertErr.Error(), http.StatusInternalServerError)
			return
		}
		writer.WriteHeader(http.StatusNoContent)
	}))
	server := httptest.NewServer(telemetry.HTTPServerMiddleware(telemetry.HTTPServerConfig{TracerName: "github.com/domainry/domainry-integration/acceptance", ListenerGroup: "acceptance"}, handler))
	defer server.Close()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, server.URL+"/integration/v1/connections/primary", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("connection HTTP status=%d", response.StatusCode)
	}

	workers := NewWorkerStore(database, dialect, delivery, nil, "trace-acceptance-worker")
	if _, err = workers.ProcessDueProviderTasks(t.Context(), 1); err == nil {
		t.Fatal("failing provider task did not return its source-owned error")
	}
	var executionID, status string
	var attempt int
	if err = database.QueryRowContext(t.Context(), `SELECT trace_execution_id,status,trace_attempt FROM _integration_provider_runs WHERE workspace_id=? AND run_kind=? AND run_key=?`, "workspace-a", providerRunKindState, "poll").Scan(&executionID, &status, &attempt); err != nil {
		t.Fatal(err)
	}
	traceID := strings.TrimSpace(response.Header.Get(telemetry.RequestIDHeader))
	if len(traceID) != 32 || executionID == "" || status != "failed" || attempt != 1 {
		t.Fatalf("trace=%q execution=%q status=%q attempt=%d", traceID, executionID, status, attempt)
	}
	t.Logf("monitoring trace acceptance trace_id=%s execution_id=%s attempt=%d", traceID, executionID, attempt)
}
